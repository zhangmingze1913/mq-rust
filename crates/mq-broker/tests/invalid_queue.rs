//! R632: an out-of-range queue id must produce a MESSAGE_ILLEGAL response and
//! keep the connection usable (4.9.8 clients otherwise wait for their send
//! timeout, because the broker used to drop the connection).
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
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

fn start(dir: &std::path::Path, queues: i32) -> (Broker, u16) {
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
            .arg(queues.to_string())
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
        assert!(n > 0, "broker closed the connection instead of answering");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(frame) = decode_frame(&mut buf).unwrap() {
            return RemotingCommand::decode(frame).unwrap();
        }
    }
}

fn send(stream: &mut TcpStream, topic: &str, queue_id: i32) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    cmd.put_ext("producerGroup", "invalid-queue-producer");
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", queue_id.to_string());
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from_static(b"payload");
    call(stream, cmd)
}

#[test]
fn out_of_range_queue_returns_message_illegal_and_keeps_connection() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-invalid-queue-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let rejected = send(&mut stream, "invalid-queue-topic", 5);
    assert_eq!(
        rejected.code,
        response_code::MESSAGE_ILLEGAL,
        "expected MESSAGE_ILLEGAL, got {} ({:?})",
        rejected.code,
        rejected.remark
    );
    let remark = rejected.remark.unwrap_or_default();
    assert!(remark.contains("out of range"), "remark: {remark}");

    // The same connection must still serve a valid send.
    let accepted = send(&mut stream, "invalid-queue-topic", 0);
    assert_eq!(
        accepted.code,
        response_code::SUCCESS,
        "connection unusable after rejection: {} ({:?})",
        accepted.code,
        accepted.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn malformed_send_is_answered_and_connection_survives() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-malformed-send-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // SEND_MESSAGE_V2 expects the short header keys (a/b/e...); long keys are
    // rejected while parsing, which used to close the connection.
    let mut malformed = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 7);
    malformed.put_ext("producerGroup", "invalid-queue-producer");
    malformed.put_ext("topic", "malformed-topic");
    malformed.put_ext("queueId", "0");
    malformed.body = bytes::Bytes::from_static(b"payload");
    let rejected = call(&mut stream, malformed);
    assert_eq!(
        rejected.code,
        response_code::MESSAGE_ILLEGAL,
        "malformed request must be answered, got {} ({:?})",
        rejected.code,
        rejected.remark
    );

    let accepted = send(&mut stream, "malformed-topic", 0);
    assert_eq!(
        accepted.code,
        response_code::SUCCESS,
        "connection unusable after malformed request: {} ({:?})",
        accepted.code,
        accepted.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

fn pull(stream: &mut TcpStream, topic: &str, queue_id: i32) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 9);
    cmd.put_ext("consumerGroup", "invalid-queue-consumer");
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", queue_id.to_string());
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

#[test]
fn negative_queue_id_is_accepted_and_written_to_queue_zero() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-negative-queue-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // The entry check clamps -1 to queue 0; the request handed to the store must
    // carry that value too, otherwise the store rejects the raw negative id.
    let sent = send(&mut stream, "negative-queue-topic", -1);
    assert_eq!(
        sent.code,
        response_code::SUCCESS,
        "negative queue id should map to 0, got {} ({:?})",
        sent.code,
        sent.remark
    );
    let pulled = pull(&mut stream, "negative-queue-topic", 0);
    assert_eq!(pulled.code, response_code::SUCCESS, "{:?}", pulled.remark);
    assert!(
        !pulled.body.is_empty(),
        "message was not written to queue 0"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

fn send_with_props(stream: &mut TcpStream, topic: &str, properties: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 3);
    cmd.put_ext("producerGroup", "invalid-queue-producer");
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.put_ext("properties", properties);
    cmd.body = bytes::Bytes::from_static(b"payload");
    call(stream, cmd)
}

#[test]
fn oversized_topic_and_properties_follow_rocketmq_limits() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-msg-limits-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let long_topic = "t".repeat(128);
    let rejected = send(&mut stream, &long_topic, 0);
    assert_eq!(
        rejected.code,
        response_code::MESSAGE_ILLEGAL,
        "long topic accepted: {} ({:?})",
        rejected.code,
        rejected.remark
    );

    let mut properties = String::from("K\u{1}");
    properties.push_str(&"v".repeat(33_000));
    let rejected = send_with_props(&mut stream, "limits-topic", &properties);
    assert_eq!(
        rejected.code,
        response_code::MESSAGE_ILLEGAL,
        "oversized properties accepted: {} ({:?})",
        rejected.code,
        rejected.remark
    );

    // A normal request on the same connection still succeeds.
    let accepted = send(&mut stream, "limits-topic", 0);
    assert_eq!(
        accepted.code,
        response_code::SUCCESS,
        "{:?}",
        accepted.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pull_unknown_topic_returns_topic_not_exist() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-pull-topic-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let response = pull(&mut stream, "topic-that-was-never-created", 0);
    assert_eq!(
        response.code,
        response_code::TOPIC_NOT_EXIST,
        "expected TOPIC_NOT_EXIST, got {} ({:?})",
        response.code,
        response.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn oversized_batch_body_is_rejected() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-batch-limit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut cmd = RemotingCommand::request(request_code::SEND_BATCH_MESSAGE, 11);
    cmd.put_ext("a", "invalid-queue-producer");
    cmd.put_ext("b", "batch-limit-topic");
    cmd.put_ext("c", "TBW102");
    cmd.put_ext("d", "4");
    cmd.put_ext("e", "0");
    cmd.put_ext("f", "0");
    cmd.put_ext("g", mq_common::now_ms().to_string());
    cmd.put_ext("h", "0");
    cmd.put_ext("i", "");
    cmd.body = bytes::Bytes::from(vec![0u8; 5 * 1024 * 1024]);
    let rejected = call(&mut stream, cmd);
    assert_eq!(
        rejected.code,
        response_code::MESSAGE_ILLEGAL,
        "oversized batch accepted: {} ({:?})",
        rejected.code,
        rejected.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn offset_moved_records_system_event_message() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-offset-event-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let sent = send(&mut stream, "offset-event-topic", 0);
    assert_eq!(sent.code, response_code::SUCCESS, "{:?}", sent.remark);

    let mut pull_far = RemotingCommand::request(request_code::PULL_MESSAGE, 12);
    pull_far.put_ext("consumerGroup", "offset-event-group");
    pull_far.put_ext("topic", "offset-event-topic");
    pull_far.put_ext("queueId", "0");
    pull_far.put_ext("queueOffset", "5");
    pull_far.put_ext("maxMsgNums", "8");
    pull_far.put_ext("sysFlag", "0");
    pull_far.put_ext("commitOffset", "0");
    pull_far.put_ext("suspendTimeoutMillis", "0");
    pull_far.put_ext("subscription", "*");
    pull_far.put_ext("subVersion", "0");
    pull_far.put_ext("expressionType", "TAG");
    let moved = call(&mut stream, pull_far);
    assert_eq!(
        moved.code,
        response_code::PULL_OFFSET_MOVED,
        "expected PULL_OFFSET_MOVED, got {} ({:?})",
        moved.code,
        moved.remark
    );

    let mut pull_event = RemotingCommand::request(request_code::PULL_MESSAGE, 13);
    pull_event.put_ext("consumerGroup", "offset-event-audit");
    pull_event.put_ext("topic", "RMQ_SYS_OFFSET_MOVED_EVENT");
    pull_event.put_ext("queueId", "0");
    pull_event.put_ext("queueOffset", "0");
    pull_event.put_ext("maxMsgNums", "8");
    pull_event.put_ext("sysFlag", "0");
    pull_event.put_ext("commitOffset", "0");
    pull_event.put_ext("suspendTimeoutMillis", "0");
    pull_event.put_ext("subscription", "*");
    pull_event.put_ext("subVersion", "0");
    pull_event.put_ext("expressionType", "TAG");
    let event = call(&mut stream, pull_event);
    assert_eq!(event.code, response_code::SUCCESS, "{:?}", event.remark);
    // The response body is a 4.9.8 message record (binary header + JSON body);
    // a lossy view still exposes the JSON payload for this assertion.
    let body = String::from_utf8_lossy(&event.body);
    assert!(
        body.contains("offset-event-group"),
        "event body should name the group: {body:?} (len={})",
        event.body.len()
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consumer_list_without_consumers_is_an_error() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-consumer-list-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut cmd = RemotingCommand::request(request_code::GET_CONSUMER_LIST_BY_GROUP, 14);
    cmd.put_ext("consumerGroup", "group-with-no-consumers");
    let response = call(&mut stream, cmd);
    assert_eq!(
        response.code,
        response_code::SYSTEM_ERROR,
        "expected SYSTEM_ERROR, got {} ({:?})",
        response.code,
        response.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

fn query_offset(stream: &mut TcpStream, group: &str, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::QUERY_CONSUMER_OFFSET, 15);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    call(stream, cmd)
}

#[test]
fn query_offset_distinguishes_empty_store_from_pending_history() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-query-offset-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Empty queue: 4.9.8 answers SUCCESS with offset 0 for a first-boot group.
    let first = query_offset(&mut stream, "first-boot-group", "offset-state-topic");
    assert_eq!(first.code, response_code::SUCCESS, "{:?}", first.remark);
    assert_eq!(first.ext("offset"), Some("0"));

    // Once the queue holds a message at offset 0, the broker must answer
    // QUERY_NOT_FOUND so the client applies its consume-from policy.
    let sent = send(&mut stream, "offset-state-topic", 0);
    assert_eq!(sent.code, response_code::SUCCESS, "{:?}", sent.remark);
    let second = query_offset(&mut stream, "first-boot-group", "offset-state-topic");
    assert_eq!(
        second.code,
        response_code::QUERY_NOT_FOUND,
        "expected QUERY_NOT_FOUND, got {} ({:?})",
        second.code,
        second.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn heartbeat_creates_retry_topic_for_consumer_group() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-heartbeat-retry-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 1);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let body = serde_json::json!({
        "clientID": "heartbeat-client",
        "consumerDataSet": [{
            "groupName": "retry-create-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": []
        }]
    });
    let mut heartbeat = RemotingCommand::request(request_code::HEART_BEAT, 16);
    heartbeat.body = bytes::Bytes::from(body.to_string());
    let response = call(&mut stream, heartbeat);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "{:?}",
        response.remark
    );

    let mut pull_retry = RemotingCommand::request(request_code::PULL_MESSAGE, 17);
    pull_retry.put_ext("consumerGroup", "retry-create-group");
    pull_retry.put_ext("topic", "%RETRY%retry-create-group");
    pull_retry.put_ext("queueId", "0");
    pull_retry.put_ext("queueOffset", "0");
    pull_retry.put_ext("maxMsgNums", "8");
    pull_retry.put_ext("sysFlag", "0");
    pull_retry.put_ext("commitOffset", "0");
    pull_retry.put_ext("suspendTimeoutMillis", "0");
    pull_retry.put_ext("subscription", "*");
    pull_retry.put_ext("subVersion", "0");
    pull_retry.put_ext("expressionType", "TAG");
    let retry = call(&mut stream, pull_retry);
    assert_ne!(
        retry.code,
        response_code::TOPIC_NOT_EXIST,
        "heartbeat should have created the retry topic: {:?}",
        retry.remark
    );
    assert_eq!(
        retry.code,
        response_code::PULL_NOT_FOUND,
        "{:?}",
        retry.remark
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
