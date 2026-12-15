//! QUERY_ASSIGNMENT (400): POP mode returns all topic queues.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};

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
fn query_assignment_returns_topic_queues() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-assignment-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
    let err = log.try_clone().unwrap();
    let _broker = Broker {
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
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
        dir: dir.clone(),
    };

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut stream = None;
    while Instant::now() < deadline {
        if let Ok(connected) = TcpStream::connect(("127.0.0.1", port)) {
            stream = Some(connected);
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut stream = stream.expect("broker did not start");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut request = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, 1);
    request.body = br#"{"topic":"assign-topic","consumerGroup":"g","clientId":"c","messageModel":"CLUSTERING"}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, request);
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    let assignments = body["messageQueueAssignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 1, "{body}");
    assert_eq!(assignments[0]["messageQueue"]["topic"], "assign-topic");
    assert_eq!(assignments[0]["messageQueue"]["brokerName"], "broker-a");
    assert_eq!(assignments[0]["mode"], "POP");

    let mut retry = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, 2);
    retry.body = br#"{"topic":"%RETRY%g","consumerGroup":"g","clientId":"c"}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, retry);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["messageQueueAssignments"][0]["mode"], "PULL");
}
