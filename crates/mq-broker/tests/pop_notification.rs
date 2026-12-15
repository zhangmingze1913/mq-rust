//! POP NOTIFICATION (200054) and POLLING_INFO (200055).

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

fn create_topic(stream: &mut TcpStream, topic: &str) {
    let mut cmd = RemotingCommand::request(17, 1);
    cmd.put_ext("topic", topic);
    cmd.put_ext("perm", "6");
    assert_eq!(call(stream, cmd).code, response_code::SUCCESS);
}

fn notification(stream: &mut TcpStream, topic: &str, group: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(mq_protocol::request_code::NOTIFICATION, 2);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("pollTime", "0");
    cmd.put_ext("bornTime", mq_common::now_ms().to_string());
    call(stream, cmd)
}

#[test]
fn notification_reports_available_messages() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-pop-notification-{}-{}",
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

    create_topic(&mut stream, "nt");
    create_topic(&mut stream, "empty");

    let mut send = RemotingCommand::request(mq_protocol::request_code::SEND_MESSAGE, 3);
    send.put_ext("producerGroup", "pg");
    send.put_ext("topic", "nt");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"notify-payload");
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    let reply = notification(&mut stream, "nt", "gnotify");
    assert_eq!(reply.code, response_code::SUCCESS, "{reply:?}");
    assert_eq!(reply.ext("hasMsg"), Some("true"));
    assert_eq!(reply.ext("pollingFull"), Some("false"));

    let reply = notification(&mut stream, "empty", "gnotify");
    assert_eq!(reply.code, response_code::SUCCESS, "{reply:?}");
    assert_eq!(reply.ext("hasMsg"), Some("false"));

    let mut info = RemotingCommand::request(mq_protocol::request_code::POLLING_INFO, 4);
    info.put_ext("consumerGroup", "gnotify");
    info.put_ext("topic", "nt");
    info.put_ext("queueId", "0");
    let reply = call(&mut stream, info);
    assert_eq!(reply.code, response_code::SUCCESS, "{reply:?}");
    assert_eq!(reply.ext("pollingNum"), Some("0"));

    let _ = std::fs::remove_dir_all(&dir);
}
