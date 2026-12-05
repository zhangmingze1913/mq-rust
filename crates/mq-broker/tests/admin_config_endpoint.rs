//! R754: the admin /config route exposes runtime config overrides.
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
        let ready = TcpStream::connect(("127.0.0.1", port)).is_ok()
            && TcpStream::connect(("127.0.0.1", admin)).is_ok();
        if ready {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (broker, port, admin)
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

#[test]
fn admin_config_exposes_runtime_overrides() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-config-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port, admin) = start(&dir);

    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut update = RemotingCommand::request(25, 1);
    update.body = bytes::Bytes::from_static(b"enableDetailStat=true\n");
    assert_eq!(call(&mut stream, update).code, response_code::SUCCESS);

    let mut http = TcpStream::connect(("127.0.0.1", admin)).expect("admin connect");
    http.write_all(b"GET /config HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut raw = Vec::new();
    http.read_to_end(&mut raw).expect("read admin response");
    let text = String::from_utf8_lossy(&raw);
    assert!(text.contains("200 OK"), "response: {text}");
    let body = text.split("\r\n\r\n").nth(1).unwrap_or("");
    let json: serde_json::Value = serde_json::from_str(body).expect("config json");
    assert_eq!(
        json["overrides"]["enableDetailStat"].as_str(),
        Some("true"),
        "body: {body}"
    );
    assert!(json["storeRoot"].as_str().is_some_and(|s| !s.is_empty()));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
