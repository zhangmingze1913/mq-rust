//! R624: 4.9.8 retry backoff. `%RETRY%` messages are delayed by
//! `delayLevel = 3 + reconsumeTimes` (MQ_RETRY_DELAY_MS overrides the table for
//! tests), while exhausted messages go to `%DLQ%` immediately.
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

fn start(dir: &std::path::Path, retry_delay_ms: u64) -> (Broker, u16) {
    for _ in 0..5 {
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
            .env("MQ_RETRY_DELAY_MS", retry_delay_ms.to_string())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        let mut broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
            dir: dir.to_path_buf(),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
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

fn send(stream: &mut TcpStream, topic: &str, body: &'static [u8]) -> String {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    cmd.put_ext("producerGroup", "retry-producer");
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from_static(body);
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "send failed: {:?}", resp.remark);
    resp.ext("msgId")
        .expect("send response must carry msgId")
        .to_string()
}

fn send_back(stream: &mut TcpStream, group: &str, origin_msg_id: &str, max: i32) {
    let mut cmd = RemotingCommand::request(request_code::CONSUMER_SEND_MSG_BACK, 2);
    cmd.put_ext("group", group);
    cmd.put_ext("originMsgId", origin_msg_id);
    cmd.put_ext("maxReconsumeTimes", max.to_string());
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "send-back failed: {:?}", resp.remark);
}

fn pull(stream: &mut TcpStream, topic: &str, group: &str) -> (i32, usize) {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 3);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", "0");
    cmd.put_ext("maxMsgNums", "8");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    cmd.put_ext("subscription", "*");
    cmd.put_ext("subVersion", "0");
    cmd.put_ext("expressionType", "TAG");
    let resp = call(stream, cmd);
    (resp.code, count_messages(&resp.body))
}

fn count_messages(body: &bytes::Bytes) -> usize {
    let mut count = 0;
    let mut rest = body.as_ref();
    while rest.len() >= 4 {
        let size = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        if size < 4 || size > rest.len() {
            break;
        }
        rest = &rest[size..];
        count += 1;
    }
    count
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn retry_is_delayed_before_redelivery() {
    let dir = temp_dir("retry-delay");
    let (broker, port) = start(&dir, 300);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let msg_id = send(&mut stream, "retry-topic", b"retry-payload");
    send_back(&mut stream, "retry-group", &msg_id, 16);

    // Immediately after send-back the retry topic must still be empty.
    let (code, count) = pull(&mut stream, "%RETRY%retry-group", "retry-group");
    assert_ne!(code, 0, "retry message must not be visible yet");
    assert_eq!(count, 0);

    // MQ_RETRY_DELAY_MS=300, plus consume-queue dispatch: poll up to 5s.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let (_, count) = pull(&mut stream, "%RETRY%retry-group", "retry-group");
        if count == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "retry message never became visible"
        );
    }

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn exhausted_retry_goes_to_dlq_immediately() {
    let dir = temp_dir("retry-dlq");
    let (broker, port) = start(&dir, 300);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let msg_id = send(&mut stream, "dlq-source", b"dlq-payload");
    // next_retry = 1 > max(0), so the message goes straight to %DLQ%.
    send_back(&mut stream, "dlq-group", &msg_id, 0);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (_, count) = pull(&mut stream, "%DLQ%dlq-group", "dlq-group");
        if count == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
        assert!(Instant::now() < deadline, "DLQ message never appeared");
    }

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
