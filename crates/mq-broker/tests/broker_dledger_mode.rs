//! Broker DLedger mode: the embedded DLedger Remoting endpoint answers heartbeats.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use mq_protocol::{decode_frame, dledger_code, response_code, RemotingCommand};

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

#[test]
fn broker_dledger_endpoint_answers_heartbeat() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-mode-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
    let dledger = free_port();
    let dledger_addr = format!("127.0.0.1:{dledger}");
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
    let err = log.try_clone().unwrap();
    let broker = Broker {
        child: Command::new(env!("CARGO_BIN_EXE_mq-broker"))
            .arg("--listen")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--advertise-addr")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--store-root")
            .arg(&dir)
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
            .arg("--enable-dledger")
            .arg("--dledger-self-id")
            .arg("n1")
            .arg("--dledger-listen")
            .arg(&dledger_addr)
            .arg("--dledger-peers")
            .arg(format!("n1@{dledger_addr}"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
        dir: dir.clone(),
    };

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut reply = None;
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", dledger)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut cmd = RemotingCommand::request(dledger_code::HEART_BEAT, 1);
            cmd.body = br#"{"group":"mq-rust-dledger","localId":"n1","remoteId":"n1"}"#
                .to_vec()
                .into();
            reply = Some(call(&mut stream, cmd));
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let reply = reply.expect("DLedger endpoint did not start");
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], 200, "{body}");

    let mut stream = TcpStream::connect(("127.0.0.1", dledger)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut append = RemotingCommand::request(dledger_code::APPEND, 2);
    append.body = br#"{"group":"mq-rust-dledger","localId":"n1","term":1,"body":"hello"}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, append);
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], 200, "{body}");
    assert!(body["index"].as_u64().is_some(), "{body}");

    let mut get = RemotingCommand::request(dledger_code::GET, 3);
    get.body = br#"{"group":"mq-rust-dledger","localId":"n1","beginIndex":1,"maxSize":0}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, get);
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    let entries = body["entries"].as_array().unwrap();
    assert!(!entries.is_empty(), "{body}");

    // A broker SEND is routed through DLedger APPEND before local append.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let producer =
        mq_client::Producer::new("dl-producer", vec![]).with_broker(format!("127.0.0.1:{port}"));
    runtime
        .block_on(producer.send(mq_common::Message::new("dl-topic", "routed-body")))
        .expect("send through DLedger routing");
    drop(broker);
}

#[test]
fn enable_dledger_requires_a_listen_address() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-invalid-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
    let output = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(&dir)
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
        .arg("--enable-dledger")
        .output()
        .expect("run mq-broker");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "stderr: {stderr}");
    assert!(
        stderr.contains("--enable-dledger requires --dledger-listen"),
        "stderr: {stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
