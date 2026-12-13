//! Admin message query by key: broker /messages/query.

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
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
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

fn http(port: u16, path: &str) -> (String, String) {
    http_method(port, "GET", path)
}

fn http_method(port: u16, method: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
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
fn queries_messages_by_key() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-query-{}-{}",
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
    let producer = Producer::new("query-producer", vec![]).with_broker(format!("127.0.0.1:{port}"));
    let mut message = Message::new("QueryTopic", "query-body");
    message.keys = Some("QUERY-KEY".into());
    runtime.block_on(producer.send(message)).unwrap();

    let (status, body) = http(
        admin,
        "/messages/query?topic=QueryTopic&key=QUERY-KEY&max=10",
    );
    assert!(status.contains("200"), "{status} {body}");
    let reply: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(reply["count"], 1, "{body}");
    assert!(reply["messages"][0]["msg_id"].as_str().is_some());
    assert_eq!(reply["messages"][0]["body"], "query-body");

    let (status, body) = http_method(
        admin,
        "POST",
        "/groups/reset-offset?group=query-group&topic=QueryTopic&queue=0&offset=7",
    );
    assert!(status.contains("200"), "{status} {body}");
    let reset: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(reset["offset"], 7, "{body}");
    let (status, body) = http(
        admin,
        "/groups/offset?group=query-group&topic=QueryTopic&queue=0",
    );
    assert!(status.contains("200"), "{status} {body}");
    let offset: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(offset["offset"], 7, "{body}");

    let (status, body) = http_method(
        admin,
        "POST",
        "/groups/reset-offset-by-time?group=time-group&topic=QueryTopic&timestamp=0",
    );
    assert!(status.contains("200"), "{status} {body}");
    let reset: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(reset["offsets"]["0"], 0, "{body}");

    let future = i64::MAX / 2;
    let (status, body) = http_method(
        admin,
        "POST",
        &format!("/groups/reset-offset-by-time?group=time-group&topic=QueryTopic&timestamp={future}"),
    );
    assert!(status.contains("200"), "{status} {body}");
    let reset: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(reset["offsets"]["0"], 1, "{body}");
}
