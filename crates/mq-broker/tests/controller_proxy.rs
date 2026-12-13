//! Broker admin controller routes proxied to an external mq-controller HTTP service.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mq_controller::serve;
use mq_controller::service::ControllerService;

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

fn start_broker(dir: &std::path::Path, controller: &str) -> (Broker, u16) {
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
        .env("MQ_CONTROLLER_HTTP", controller)
        .env("MQ_CONTROLLER_CLUSTER", "cluster-a")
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
            return (broker, admin);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "broker did not start: {:?}",
        std::fs::read_to_string(dir.join("broker.log"))
    );
}

fn http(port: u16, method: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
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
fn admin_controller_routes_forward_to_external_service() {
    let controller_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let controller_addr = controller_listener.local_addr().unwrap();
    let service = Arc::new(Mutex::new(ControllerService::new()));
    std::thread::spawn(move || {
        let _ = serve(controller_listener, service);
    });

    let dir = std::env::temp_dir().join(format!(
        "mq-rust-controller-proxy-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let (_broker, admin) = start_broker(&dir, &format!("http://{controller_addr}"));

    let (status, body) = http(admin, "POST", "/controller/register?addr=broker-a");
    assert!(status.contains("200"), "{status} {body}");
    assert!(body.contains("\"registered\""), "{body}");

    let (status, body) = http(admin, "POST", "/controller/elect?addr=broker-a");
    assert!(status.contains("200"), "{status} {body}");

    let (status, body) = http(admin, "POST", "/controller/heartbeat?addr=broker-a");
    assert!(status.contains("200"), "{status} {body}");
    assert!(body.contains("heartbeat"), "{body}");

    let (status, body) = http(admin, "GET", "/controller/status");
    assert!(status.contains("200"), "{status} {body}");
    assert!(body.contains("broker-a"), "{body}");
}
