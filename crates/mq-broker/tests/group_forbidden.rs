//! UPDATE_AND_GET_GROUP_FORBIDDEN (353) and PULL enforcement.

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

fn forbidden(
    stream: &mut TcpStream,
    group: &str,
    topic: &str,
    readable: Option<&str>,
) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(353, 1);
    cmd.put_ext("group", group);
    cmd.put_ext("topic", topic);
    if let Some(readable) = readable {
        cmd.put_ext("readable", readable);
    }
    call(stream, cmd)
}

fn pull(stream: &mut TcpStream, group: &str, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(mq_protocol::request_code::PULL_MESSAGE, 2);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", "0");
    cmd.put_ext("maxMsgNums", "1");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    call(stream, cmd)
}

#[test]
fn group_forbidden_blocks_pull_and_persists() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-group-forbidden-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    {
        let _broker = spawn(&dir, port);
        let mut stream = connect(port);

        let mut create = RemotingCommand::request(17, 3);
        create.put_ext("topic", "gt");
        create.put_ext("perm", "6");
        assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

        let reply = forbidden(&mut stream, "g1F", "gt", Some("false"));
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["readable"], false, "{body}");

        let reply = pull(&mut stream, "g1F", "gt");
        assert_eq!(reply.code, response_code::NO_PERMISSION, "{reply:?}");

        let reply = forbidden(&mut stream, "g1F", "gt", Some("true"));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["readable"], true, "{body}");
        let reply = pull(&mut stream, "g1F", "gt");
        assert_ne!(reply.code, response_code::NO_PERMISSION, "{reply:?}");

        // Restore the forbidden state and restart to check persistence.
        forbidden(&mut stream, "g1F", "gt", Some("false"));
    }
    std::thread::sleep(Duration::from_secs(1));
    {
        let _broker = spawn(&dir, port);
        let mut stream = connect(port);
        let reply = forbidden(&mut stream, "g1F", "gt", None);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["readable"], false, "{body}");
        let reply = pull(&mut stream, "g1F", "gt");
        assert_eq!(reply.code, response_code::NO_PERMISSION, "{reply:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
