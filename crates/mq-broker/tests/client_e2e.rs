//! End-to-end: `mq-client` against a real `mq-broker` process.
//!
//! The broker is spawned as the actual binary (`CARGO_BIN_EXE_mq-broker`) on
//! ephemeral ports, so this exercises the real Remoting server, CommitLog,
//! ConsumeQueue and the client's frame encoding/decoding together.

use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mq_client::{Consumer, Producer};
use mq_common::Message;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn spawn_broker(dir: &std::path::Path, port: u16) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--queues")
        .arg("4")
        .arg("--register-interval-ms")
        .arg("0")
        .arg("--trace-enabled")
        .arg("false")
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mq-broker");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return child;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("broker did not start listening on {port}");
}

#[test]
fn client_sends_and_pulls_through_a_real_broker() {
    let dir = temp_dir("client-e2e");
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let mut child = spawn_broker(&dir, port);
    let addr = format!("127.0.0.1:{port}");

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let producer = Producer::new("e2e-producer", vec![]).with_broker(addr.clone());
    let mut sent = Vec::new();
    for seq in 0..3 {
        let body = format!("hello-{seq}");
        let result = runtime
            .block_on(producer.send(Message::new("e2e-topic", body.clone())))
            .unwrap();
        assert!(!result.msg_id.is_empty(), "broker must return a msgId");
        assert_eq!(result.queue_id, 0);
        sent.push(body);
    }

    let consumer = Consumer::new("e2e-consumer", vec![]).with_broker(addr);
    let deadline = Instant::now() + Duration::from_secs(10);
    let messages = loop {
        let result = runtime
            .block_on(consumer.pull("e2e-topic", 0, 0, 32))
            .expect("pull");
        if result.messages.len() >= sent.len() {
            break result.messages;
        }
        assert!(
            Instant::now() < deadline,
            "expected {} messages, got {}",
            sent.len(),
            result.messages.len()
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let bodies: Vec<String> = messages
        .iter()
        .map(|message| String::from_utf8_lossy(&message.body).to_string())
        .collect();
    assert_eq!(bodies, sent);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
