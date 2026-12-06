//! R781: /metrics exposes KV and ACL gauges.
use bytes::BytesMut;
use mq_protocol::{decode_frame, response_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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
        .expect("bind ephemeral port")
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
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && TcpStream::connect(("127.0.0.1", metrics)).is_ok()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (broker, port, metrics)
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    let opaque = cmd.opaque;
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = decode_frame(&mut buf).unwrap() {
            let response = RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}

fn scrape(port: u16) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("metrics connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).expect("read metrics");
    String::from_utf8_lossy(&raw).to_string()
}

#[test]
fn metrics_expose_kv_and_acl_gauges() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-metrics-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port, metrics) = start(&dir);

    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut put = RemotingCommand::request(100, 1);
    put.put_ext("namespace", "metrics-ns");
    put.put_ext("key", "metrics-key");
    put.put_ext("value", "metrics-value");
    assert_eq!(call(&mut stream, put).code, response_code::SUCCESS);

    // The stats loop refreshes gauges every 5s.
    std::thread::sleep(Duration::from_millis(6000));
    let text = scrape(metrics);
    assert!(text.contains("200 OK"), "response: {text}");
    assert!(text.contains("mq_broker_kv_entries 1"), "metrics: {text}");
    assert!(text.contains("mq_broker_acl_accounts 0"), "metrics: {text}");

    drop(stream);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn metrics_expose_send_latency_histogram() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-send-hist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port, metrics) = start(&dir);

    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut send = RemotingCommand::request(mq_protocol::request_code::SEND_MESSAGE, 1);
    send.put_ext("producerGroup", "hist-producer");
    send.put_ext("topic", "hist-topic");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"hist-body");
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    let text = scrape(metrics);
    assert!(text.contains("200 OK"), "response: {text}");
    assert!(
        text.contains("mq_broker_send_latency_us_bucket{le=\"+Inf\"} 1"),
        "metrics: {text}"
    );
    assert!(
        text.contains("mq_broker_send_latency_us_count 1"),
        "metrics: {text}"
    );

    drop(stream);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
