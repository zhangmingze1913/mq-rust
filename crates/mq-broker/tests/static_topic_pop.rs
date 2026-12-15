//! POP on a static topic follows hostedQueues logical->physical mapping.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use mq_protocol::{decode_frame, response_code, RemotingCommand};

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

fn spawn(dir: &std::path::Path, port: u16) -> Broker {
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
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
    }
}

fn connect(port: u16) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return stream;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("broker did not start");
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

fn pop(stream: &mut TcpStream, queue_id: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(mq_protocol::request_code::POP_MESSAGE, 5);
    cmd.put_ext("consumerGroup", "gpop");
    cmd.put_ext("topic", "stpop");
    cmd.put_ext("queueId", queue_id);
    cmd.put_ext("maxMsgNums", "1");
    cmd.put_ext("invisibleTime", "60000");
    cmd.put_ext("pollTime", "0");
    cmd.put_ext("bornTime", mq_common::now_ms().to_string());
    cmd.put_ext("initMode", "0");
    cmd.put_ext("attemptId", "1");
    call(stream, cmd)
}

#[test]
fn pop_routes_logical_queue_through_static_mapping() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-static-pop-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let _broker = spawn(&dir, port);
    let mut stream = connect(port);

    let mut create = RemotingCommand::request(17, 1);
    create.put_ext("topic", "stpop");
    create.put_ext("perm", "6");
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    let mapping = r#"{"topic":"stpop","hostedQueues":{"0":[{"brokerName":"broker-a","logicalQueueId":0,"physicalQueueId":0}],"1":[{"brokerName":"broker-a","logicalQueueId":1,"physicalQueueId":0}]}}"#;
    let mut cmd = RemotingCommand::request(513, 2);
    cmd.put_ext("topic", "stpop");
    cmd.put_ext("perm", "6");
    cmd.body = mapping.as_bytes().to_vec().into();
    assert_eq!(call(&mut stream, cmd).code, response_code::SUCCESS);

    let mut send = RemotingCommand::request(mq_protocol::request_code::SEND_MESSAGE, 3);
    send.put_ext("producerGroup", "pg");
    send.put_ext("topic", "stpop");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"hello-static-pop");
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    // Logical queue 1 maps to local physical queue 0.
    let reply = pop(&mut stream, "1");
    assert_eq!(reply.code, response_code::SUCCESS, "{reply:?}");
    assert!(
        reply.body.windows(16).any(|w| w == b"hello-static-pop"),
        "mapped POP did not return the message"
    );

    // Unmapped physical 1 is out of range for this 1-queue broker.
    let reply = pop(&mut stream, "7");
    assert!(
        reply.code != response_code::SUCCESS
            || reply.body.windows(16).all(|w| w != b"hello-static-pop"),
        "{reply:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
