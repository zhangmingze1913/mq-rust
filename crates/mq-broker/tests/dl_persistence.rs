//! The broker's DLedger log survives a broker restart through the store snapshot.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use mq_protocol::{decode_frame, dledger_code, response_code, RemotingCommand};

struct Broker {
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn(dir: &std::path::Path, port: u16, dledger: u16, admin: u16) -> Broker {
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    Broker {
        child: Command::new(env!("CARGO_BIN_EXE_mq-broker"))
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
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .arg("--enable-dledger")
            .arg("--dledger-self-id")
            .arg("n1")
            .arg("--dledger-listen")
            .arg(format!("127.0.0.1:{dledger}"))
            .arg("--dledger-peers")
            .arg(format!("n1@127.0.0.1:{dledger}"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
    }
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    let opaque = cmd.opaque;
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buffer = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let read = stream.read(&mut chunk).unwrap();
        assert!(read > 0);
        buffer.extend_from_slice(&chunk[..read]);
        while let Some(frame) = decode_frame(&mut buffer).unwrap() {
            let response = RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}

fn entries(dledger: u16) -> usize {
    let mut stream = TcpStream::connect(("127.0.0.1", dledger)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut get = RemotingCommand::request(dledger_code::GET, 7);
    get.body = br#"{"group":"mq-rust-dledger","localId":"n1","beginIndex":1,"maxSize":32}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, get);
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    body["entries"].as_array().map(Vec::len).unwrap_or(0)
}

#[test]
fn dledger_log_survives_broker_restart() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let dledger = free_port();
    let admin = free_port();
    {
        let _broker = spawn(&dir, port, dledger, admin);
        let deadline = Instant::now() + Duration::from_secs(15);
        let mut sent = false;
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                let producer = mq_client::Producer::new("dl-persist", vec![])
                    .with_broker(format!("127.0.0.1:{port}"));
                if runtime
                    .block_on(producer.send(mq_common::Message::new("dl-persist-topic", "p")))
                    .is_ok()
                {
                    sent = true;
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        assert!(sent, "send before restart failed");
        assert!(entries(dledger) >= 1, "no entries before restart");
        use std::io::Write;
        let mut stream = TcpStream::connect(("127.0.0.1", admin)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let request = "GET /dledger HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(response.contains("\"enabled\":true"), "{response}");
        assert!(response.contains("\"lastIndex\""), "{response}");
    }
    // Broker exited; wait for the port to be free.
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(("127.0.0.1", dledger)).is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }

    let _restarted = spawn(&dir, port, dledger, admin);
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut restored = 0;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", dledger)).is_ok() {
            restored = entries(dledger);
            if restored >= 1 {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(restored >= 1, "DLedger log was not restored after restart");
    let _ = std::fs::remove_dir_all(&dir);
}
