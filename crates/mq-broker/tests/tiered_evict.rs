//! Tiered eviction: closed local segments with a tiered copy are removed.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mq_client::Producer;
use mq_common::Message;

struct Broker {
    child: Child,
    dir: std::path::PathBuf,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start(dir: &std::path::Path) -> (Broker, u16, u16) {
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
    let err = log.try_clone().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_mq-broker"));
    command
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--queues")
        .arg("1")
        .arg("--commitlog-shards")
        .arg("1")
        .arg("--commitlog-segment-bytes")
        .arg("2048")
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .env("MQ_TIERED_ALLOW_EVICT", "1")
        .env("MQ_TIERED_AUTO_OFFLOAD_MS", "150")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && TcpStream::connect(("127.0.0.1", admin)).is_ok()
        {
            return (broker, port, admin);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "broker did not start: {:?}",
        std::fs::read_to_string(dir.join("broker.log"))
    );
}

fn http(port: u16, method: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("admin connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    (
        head.lines().next().unwrap_or("").to_string(),
        body.to_string(),
    )
}

#[test]
fn evicts_closed_segments_after_offload() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-tiered-evict-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let (_broker, port, admin) = start(&dir);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let producer = Producer::new("evict-producer", vec![]).with_broker(format!("127.0.0.1:{port}"));
    for seq in 0..20 {
        runtime
            .block_on(producer.send(Message::new(
                "evict-topic",
                format!("evict-body-{seq:02}").repeat(64),
            )))
            .unwrap();
    }

    // The background offloader should have copied segments by now.
    std::thread::sleep(Duration::from_millis(900));
    let (status, body) = http(admin, "GET", "/tiered/stat");
    assert!(status.contains("200"), "{status} {body}");
    let stat: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        stat["segments"].as_u64().unwrap_or(0) >= 1,
        "auto offload stat: {body}"
    );

    let (status, body) = http(admin, "POST", "/tiered/offload");
    assert!(status.contains("200"), "{status} {body}");
    let (status, body) = http(admin, "POST", "/tiered/evict?max_bytes=1");
    assert!(status.contains("200"), "{status} {body}");
    let limited: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(limited["limited"].as_bool(), Some(true), "{body}");
    assert!(limited["bytes"].as_u64().unwrap_or(1) <= 1, "{body}");

    let (status, body) = http(admin, "POST", "/tiered/evict");
    assert!(status.contains("200"), "{status} {body}");
    let report: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        report["evicted"].as_u64().unwrap_or(0) >= 1,
        "evict report: {body}"
    );
    assert_eq!(report["skipped"].as_u64().unwrap_or(1), 0, "{body}");
}
