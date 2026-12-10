//! 4.9.8 SLAVE role behavior: slaves reject writes with SLAVE_NOT_AVAILABLE(11)
//! and, unless slaveReadEnable is on, answer every pull with
//! PULL_RETRY_IMMEDIATELY(20) pointing at the master.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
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

/// Tests in this file run in parallel and each reserves three ephemeral
/// ports; serialising them avoids two tests claiming the same port between
/// the probe and the broker bind.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn start(dir: &std::path::Path, extra_args: &[&str]) -> (Broker, u16) {
    for _ in 0..5 {
        // A failed attempt drops its Broker, whose Drop removes the store dir;
        // recreate it before the next attempt.
        std::fs::create_dir_all(dir).unwrap();
        let port = free_port();
        let metrics = free_port();
        let admin = free_port();
        std::fs::create_dir_all(dir).expect("recreate store dir");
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
            .arg("--flush-disk-type")
            .arg("async")
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{metrics}"))
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{admin}"))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        for arg in extra_args {
            command.arg(arg);
        }
        let mut broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
            dir: dir.to_path_buf(),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            // An ephemeral-port collision makes the child exit; retry instead
            // of waiting the full deadline and talking to a stranger.
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                // Guard against a port that another test grabbed between the
                // probe and the bind: the child exits and the socket resets.
                std::thread::sleep(Duration::from_millis(50));
                if broker.child.try_wait().ok().flatten().is_none() {
                    return (broker, port);
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = broker.child.kill();
        let _ = broker.child.wait();
    }
    panic!("could not start a broker");
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(frame) = decode_frame(&mut buf).unwrap() {
            return RemotingCommand::decode(frame).unwrap();
        }
    }
}

fn send(stream: &mut TcpStream) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    cmd.put_ext("producerGroup", "slave-producer");
    cmd.put_ext("topic", "slave-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from_static(b"payload");
    call(stream, cmd)
}

fn pull(stream: &mut TcpStream) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 2);
    cmd.put_ext("consumerGroup", "slave-group");
    cmd.put_ext("topic", "slave-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", "0");
    cmd.put_ext("maxMsgNums", "8");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    cmd.put_ext("subscription", "*");
    cmd.put_ext("subVersion", "0");
    cmd.put_ext("expressionType", "TAG");
    call(stream, cmd)
}

fn create_topic(stream: &mut TcpStream, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(17, 4);
    cmd.put_ext("topic", topic);
    cmd.put_ext("perm", "6");
    call(stream, cmd)
}

fn scenario(extra_args: &[&str], expect_send: i32, expect_pull: i32, expect_suggest: &str) {
    let _serial = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-slave-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, extra_args);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let sent = send(&mut stream);
    assert_eq!(
        sent.code, expect_send,
        "send code with args {extra_args:?}: {:?}",
        sent.remark
    );
    // 4.9.8 answers TOPIC_NOT_EXIST for a missing topic even on a slave, so the
    // slave read/role behaviour is exercised after creating the topic.
    let created = create_topic(&mut stream, "slave-topic");
    assert_eq!(created.code, 0, "create topic: {:?}", created.remark);
    let pulled = pull(&mut stream);
    assert_eq!(
        pulled.code, expect_pull,
        "pull code with args {extra_args:?}: {:?}",
        pulled.remark
    );
    assert_eq!(
        pulled.ext("suggestWhichBrokerId"),
        Some(expect_suggest),
        "suggest with args {extra_args:?}"
    );

    drop(broker);
}

#[test]
fn slave_role_rejects_writes_and_pulls() {
    scenario(&["--broker-role", "slave"], 11, 20, "0");
}

#[test]
fn slave_role_with_slave_read_serves_pulls() {
    scenario(
        &["--broker-role", "slave", "--slave-read-enable"],
        11,
        19,
        "0",
    );
}

#[test]
fn master_role_still_writes_and_pulls() {
    // The message sent just before the pull is visible, so the pull succeeds.
    scenario(&[], 0, 0, "0");
}
