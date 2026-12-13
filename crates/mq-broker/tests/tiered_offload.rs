//! Tiered admin endpoints: offload local commitlog snapshots and report stats.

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
        .arg("4")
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
fn tiered_offload_and_stat() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-tiered-admin-{}-{}",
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
    let producer =
        Producer::new("tiered-producer", vec![]).with_broker(format!("127.0.0.1:{port}"));
    runtime
        .block_on(producer.send(Message::new("tiered-topic", "tiered-body")))
        .unwrap();

    // A 1-byte budget cannot copy a whole segment: the round is limited.
    let (status, body) = http(admin, "POST", "/tiered/offload?max_bytes=1");
    assert!(status.contains("200"), "{status} {body}");
    let limited: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(limited["limited"].as_bool(), Some(true), "{body}");
    assert!(limited["bytes"].as_u64().unwrap_or(1) <= 1, "{body}");

    let (status, body) = http(admin, "POST", "/tiered/offload");
    assert!(status.contains("200"), "{status} {body}");
    let report: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        report["offloaded"].as_u64().unwrap_or(0) >= 1,
        "report: {body}"
    );

    let (status, body) = http(admin, "POST", "/tiered/offload");
    assert!(status.contains("200"), "{status} {body}");
    let report: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        report["skipped"].as_u64().unwrap_or(0) >= 1,
        "report: {body}"
    );

    let (status, body) = http(admin, "GET", "/tiered/stat");
    assert!(status.contains("200"), "{status} {body}");
    let stat: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(stat["segments"].as_u64().unwrap_or(0) >= 1, "stat: {body}");
    assert!(stat["bytes"].as_u64().unwrap_or(0) >= 1, "stat: {body}");

    // Restore roundtrip: move the local segment aside, restore it from tiered.
    let (status, body) = http(admin, "GET", "/tiered/list");
    assert!(status.contains("200"), "{status} {body}");
    let list: serde_json::Value = serde_json::from_str(&body).unwrap();
    let key = list["keys"][0]["key"].as_str().unwrap().to_string();
    let rest = key.strip_prefix("commitlog-").unwrap();
    let (shard, name) = rest.split_once('-').unwrap();
    let (status, body) = http(admin, "GET", &format!("/tiered/messages?key={key}&max=10"));
    assert!(status.contains("200"), "{status} {body}");
    assert!(body.contains("tiered-body"), "messages: {body}");
    assert!(body.contains("\"count\":1"), "messages: {body}");

    let local = dir.join(format!("commitlog-{shard}")).join(name);
    assert!(local.exists(), "local segment missing: {}", local.display());
    let backup = local.with_extension("bak");
    std::fs::rename(&local, &backup).unwrap();

    let mut stream = TcpStream::connect(("127.0.0.1", admin)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let payload = serde_json::json!({"key": key}).to_string();
    write!(
        stream,
        "POST /tiered/restore HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    )
    .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    assert!(text.starts_with("HTTP/1.1 200"), "{text}");
    assert!(text.contains("\"restored\":true"), "{text}");
    assert!(local.exists(), "restored segment missing");
    assert!(std::fs::metadata(&local).unwrap().len() > 0);
    let _ = std::fs::remove_file(&backup);
}
