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

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn start(dir: &std::path::Path, extra_env: &[(&str, &str)]) -> (Broker, u16) {
    for _ in 0..5 {
        let port = free_port();
        let metrics = free_port();
        let admin = free_port();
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
        for (key, value) in extra_env {
            command.env(key, value);
        }
        let broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
            dir: dir.to_path_buf(),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return (broker, port);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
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

fn scenario(extra_env: &[(&str, &str)], expect_send: i32, expect_pull: i32, expect_suggest: &str) {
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
    let (broker, port) = start(&dir, extra_env);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let sent = send(&mut stream);
    assert_eq!(
        sent.code, expect_send,
        "send code with env {extra_env:?}: {:?}",
        sent.remark
    );
    let pulled = pull(&mut stream);
    assert_eq!(
        pulled.code, expect_pull,
        "pull code with env {extra_env:?}: {:?}",
        pulled.remark
    );
    assert_eq!(
        pulled.ext("suggestWhichBrokerId"),
        Some(expect_suggest),
        "suggest with env {extra_env:?}"
    );

    drop(broker);
}

#[test]
fn slave_role_rejects_writes_and_pulls() {
    scenario(&[("MQ_BROKER_ROLE", "slave")], 11, 20, "0");
}

#[test]
fn slave_role_with_slave_read_serves_pulls() {
    scenario(
        &[("MQ_BROKER_ROLE", "slave"), ("MQ_SLAVE_READ_ENABLE", "1")],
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
