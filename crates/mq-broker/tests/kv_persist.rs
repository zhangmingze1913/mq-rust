//! R752: PUT_KV_CONFIG entries survive a broker restart.
use bytes::BytesMut;
use mq_protocol::{decode_frame, response_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
}

impl Broker {
    fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn start(dir: &std::path::Path) -> (Broker, u16) {
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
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
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (broker, port)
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
fn kv_config_survives_restart() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-kv-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let (broker, port) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut put = RemotingCommand::request(100, 1);
    put.put_ext("namespace", "persist-ns");
    put.put_ext("key", "persist-key");
    put.put_ext("value", "persist-value");
    assert_eq!(call(&mut stream, put).code, response_code::SUCCESS);
    drop(stream);
    broker.stop();
    assert!(
        dir.join("broker-kv.json").exists(),
        "broker-kv.json was not written"
    );

    let (broker, port) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut get = RemotingCommand::request(101, 2);
    get.put_ext("namespace", "persist-ns");
    get.put_ext("key", "persist-key");
    let response = call(&mut stream, get);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("kv json");
    assert_eq!(body["value"].as_str(), Some("persist-value"));

    drop(stream);
    broker.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
