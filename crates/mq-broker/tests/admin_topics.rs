//! R648: 4.9.8 topic administration codes (21/22/23/224).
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

/// Confirm the broker on `port` answers a Remoting request before handing it
/// to the test (any response counts; ACL/validation may reject the payload).
fn probe(port: u16) -> bool {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let request = RemotingCommand::request(request_code::CHECK_CLIENT_CONFIG, 0);
    if stream.write_all(&request.encode().unwrap()).is_err() {
        return false;
    }
    let mut buf = [0u8; 1024];
    matches!(stream.read(&mut buf), Ok(n) if n > 0)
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
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                // Guard against a port that another test grabbed between the
                // probe and the bind: the child exits and the socket resets.
                std::thread::sleep(Duration::from_millis(50));
                if broker.child.try_wait().ok().flatten().is_none() && probe(port) {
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
    let opaque = cmd.opaque;
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = decode_frame(&mut buf).unwrap() {
            let response = RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}

fn body_json(response: &RemotingCommand) -> serde_json::Value {
    serde_json::from_slice(&response.body).expect("json body")
}

#[test]
fn topic_admin_codes_list_and_describe_topics() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-topics-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 3);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Auto-create the topic through a normal send.
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    send.put_ext("producerGroup", "admin-topic-producer");
    send.put_ext("topic", "admin-topic");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"payload");
    let sent = call(&mut stream, send);
    assert_eq!(sent.code, response_code::SUCCESS);

    // 23 GET_TOPIC_NAME_LIST (also covers 224 GET_TOPICS_BY_CLUSTER).
    for code in [
        request_code::GET_TOPIC_NAME_LIST,
        request_code::GET_TOPICS_BY_CLUSTER,
    ] {
        let response = call(&mut stream, RemotingCommand::request(code, 2));
        assert_eq!(response.code, response_code::SUCCESS, "code {code}");
        let json = body_json(&response);
        let topics = json
            .get("topicList")
            .and_then(|value| value.as_array())
            .expect("topicList");
        assert!(
            topics.iter().any(|topic| topic == "admin-topic"),
            "code {code} topics: {topics:?}"
        );
    }

    // 21 GET_ALL_TOPIC_CONFIG.
    let all = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_ALL_TOPIC_CONFIG, 3),
    );
    assert_eq!(all.code, response_code::SUCCESS);
    let json = body_json(&all);
    let table = json.get("topicConfigTable").expect("topicConfigTable");
    let config = table.get("admin-topic").expect("admin-topic config");
    assert_eq!(
        config.get("readQueueNums").and_then(|v| v.as_i64()),
        Some(3)
    );
    assert_eq!(
        config.get("writeQueueNums").and_then(|v| v.as_i64()),
        Some(3)
    );

    // 22 GET_TOPIC_CONFIG_LIST filters by the requested list.
    let mut list = RemotingCommand::request(request_code::GET_TOPIC_CONFIG_LIST, 4);
    list.put_ext("topicList", "admin-topic");
    let listed = call(&mut stream, list);
    assert_eq!(listed.code, response_code::SUCCESS);
    let json = body_json(&listed);
    let table = json.get("topicConfigTable").expect("topicConfigTable");
    assert_eq!(table.as_object().map(|map| map.len()), Some(1));
    assert!(table.get("admin-topic").is_some());

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consume_time_span_and_consume_queue() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-cq-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 10 + seq);
        send.put_ext("producerGroup", "cq-producer");
        send.put_ext("topic", "cq-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from(format!("cq-{seq}"));
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    // 303 QUERY_CONSUME_TIME_SPAN
    let mut span = RemotingCommand::request(request_code::QUERY_CONSUME_TIME_SPAN, 20);
    span.put_ext("topic", "cq-topic");
    span.put_ext("group", "cq-group");
    let response = call(&mut stream, span);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    let spans = json
        .get("consumeTimeSpanSet")
        .and_then(|value| value.as_array())
        .expect("consumeTimeSpanSet");
    assert_eq!(spans.len(), 1, "one write queue");
    let first = &spans[0];
    assert!(
        first
            .get("minTimeStamp")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            > 0,
        "minTimeStamp: {first}"
    );
    assert!(
        first
            .get("maxTimeStamp")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            > 0,
        "maxTimeStamp: {first}"
    );

    // 321 QUERY_CONSUME_QUEUE
    let mut cq = RemotingCommand::request(request_code::QUERY_CONSUME_QUEUE, 21);
    cq.put_ext("topic", "cq-topic");
    cq.put_ext("queueId", "0");
    cq.put_ext("index", "0");
    cq.put_ext("count", "8");
    let response = call(&mut stream, cq);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    assert_eq!(json.get("minQueueIndex").and_then(|v| v.as_i64()), Some(0));
    assert_eq!(json.get("maxQueueIndex").and_then(|v| v.as_i64()), Some(2));
    let queue_data = json
        .get("queueData")
        .and_then(|value| value.as_array())
        .expect("queueData");
    assert_eq!(queue_data.len(), 2);

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consumer_list_and_broker_stats_codes() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-consumers-{}-{}",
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

    // Register two consumers through HEART_BEAT.
    for client in ["client-a", "client-b"] {
        let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
        let body = serde_json::json!({
            "clientID": client,
            "consumerDataSet": [{
                "groupName": "consumer-list-group",
                "consumeType": "CONSUME_PASSIVELY",
                "messageModel": "CLUSTERING",
                "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
                "subscriptionDataSet": [{
                    "topic": "consumer-list-topic",
                    "subString": "*",
                    "classFilterMode": false,
                    "tagsSet": [],
                    "codeSet": [],
                    "subVersion": 1
                }]
            }]
        });
        beat.body = bytes::Bytes::from(body.to_string());
        assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);
    }

    // 38 GET_CONSUMER_LIST_BY_GROUP
    let mut list = RemotingCommand::request(request_code::GET_CONSUMER_LIST_BY_GROUP, 2);
    list.put_ext("consumerGroup", "consumer-list-group");
    let response = call(&mut stream, list);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    let ids = json
        .get("consumerIdList")
        .and_then(|value| value.as_array())
        .expect("consumerIdList");
    assert!(ids.iter().any(|id| id == "client-a"), "ids: {ids:?}");
    assert!(ids.iter().any(|id| id == "client-b"), "ids: {ids:?}");

    // 315 VIEW_BROKER_STATS_DATA: SEND_NUMS counts stored messages.
    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 10 + seq);
        send.put_ext("producerGroup", "stats-producer");
        send.put_ext("topic", "stats-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from(format!("stats-{seq}"));
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }
    let mut stats = RemotingCommand::request(request_code::VIEW_BROKER_STATS_DATA, 3);
    stats.put_ext("statsName", "SEND_NUMS");
    stats.put_ext("statsKey", "stats-topic");
    let response = call(&mut stream, stats);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    assert_eq!(
        json.get("statsMinute")
            .and_then(|value| value.get("sum"))
            .and_then(|value| value.as_i64()),
        Some(2)
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn producer_table_lists_heartbeat_producers() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-producers-{}-{}",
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

    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    let body = serde_json::json!({
        "clientID": "producer-client",
        "producerDataSet": [{ "groupName": "producer-group" }]
    });
    beat.body = bytes::Bytes::from(body.to_string());
    assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);

    let response = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_ALL_PRODUCER_INFO, 2),
    );
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    let group = json
        .get("data")
        .and_then(|value| value.get("producer-group"))
        .and_then(|value| value.as_array())
        .expect("producer group data");
    assert_eq!(group.len(), 1);
    assert_eq!(
        group[0].get("clientId").and_then(|value| value.as_str()),
        Some("producer-client")
    );
    assert!(
        group[0]
            .get("lastUpdateTimestamp")
            .and_then(|value| value.as_i64())
            .unwrap_or(0)
            > 0
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delete_expired_commitlog_keeps_live_data() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-trim-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 10 + seq);
        send.put_ext("producerGroup", "trim-producer");
        send.put_ext("topic", "trim-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from(format!("trim-{seq}"));
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let response = call(
        &mut stream,
        RemotingCommand::request(request_code::DELETE_EXPIRED_COMMITLOG, 20),
    );
    assert_eq!(response.code, response_code::SUCCESS);

    // Live data must survive the trim; the topic is still listed and the
    // message count reported by stats is intact.
    let names = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_TOPIC_NAME_LIST, 21),
    );
    assert_eq!(names.code, response_code::SUCCESS);
    let json = body_json(&names);
    assert!(json
        .get("topicList")
        .and_then(|value| value.as_array())
        .unwrap()
        .iter()
        .any(|topic| topic == "trim-topic"));

    let mut stats = RemotingCommand::request(request_code::VIEW_BROKER_STATS_DATA, 22);
    stats.put_ext("statsName", "SEND_NUMS");
    stats.put_ext("statsKey", "trim-topic");
    let stats = call(&mut stream, stats);
    assert_eq!(stats.code, response_code::SUCCESS);
    assert_eq!(
        body_json(&stats)
            .get("statsMinute")
            .and_then(|value| value.get("sum"))
            .and_then(|value| value.as_i64()),
        Some(2)
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broker_consume_stats_reports_group_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-consume-stats-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 10 + seq);
        send.put_ext("producerGroup", "consume-stats-producer");
        send.put_ext("topic", "consume-stats-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from(format!("stats-{seq}"));
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut commit = RemotingCommand::request(request_code::UPDATE_CONSUMER_OFFSET, 20);
    commit.put_ext("consumerGroup", "consume-stats-group");
    commit.put_ext("topic", "consume-stats-topic");
    commit.put_ext("queueId", "0");
    commit.put_ext("commitOffset", "1");
    assert_eq!(call(&mut stream, commit).code, response_code::SUCCESS);

    let mut stats = RemotingCommand::request(request_code::GET_BROKER_CONSUME_STATS, 21);
    stats.put_ext("isOrder", "false");
    let response = call(&mut stream, stats);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    assert_eq!(json.get("totalDiff").and_then(|v| v.as_i64()), Some(1));
    let groups = json
        .get("consumeStatsList")
        .and_then(|value| value.as_array())
        .expect("consumeStatsList");
    let entry = groups
        .iter()
        .find_map(|map| map.get("consume-stats-group"))
        .and_then(|value| value.as_array())
        .expect("group entry");
    assert_eq!(entry.len(), 1, "one ConsumeStats per topic");
    let offset_table = entry[0]
        .get("offsetTable")
        .and_then(|value| value.as_object())
        .expect("offsetTable");
    let (key, wrapper) = offset_table.iter().next().expect("queue entry");
    assert!(key.contains("consume-stats-topic"), "key: {key}");
    assert_eq!(
        wrapper.get("brokerOffset").and_then(|v| v.as_i64()),
        Some(2)
    );
    assert_eq!(
        wrapper.get("consumerOffset").and_then(|v| v.as_i64()),
        Some(1)
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consumer_running_info_is_degraded() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-running-info-{}-{}",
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

    // No consumer registered yet -> 4.9.8 CONSUMER_NOT_ONLINE.
    let mut request = RemotingCommand::request(request_code::GET_CONSUMER_RUNNING_INFO, 1);
    request.put_ext("consumerGroup", "running-group");
    request.put_ext("clientId", "running-client");
    let response = call(&mut stream, request);
    assert_eq!(response.code, response_code::CONSUMER_NOT_ONLINE);
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("not online"));

    // Register the consumer; the broker still cannot proxy the client reply.
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 2);
    let body = serde_json::json!({
        "clientID": "running-client",
        "consumerDataSet": [{
            "groupName": "running-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": []
        }]
    });
    beat.body = bytes::Bytes::from(body.to_string());
    assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);

    let mut request = RemotingCommand::request(request_code::GET_CONSUMER_RUNNING_INFO, 3);
    request.put_ext("consumerGroup", "running-group");
    request.put_ext("clientId", "running-client");
    let response = call(&mut stream, request);
    // The heartbeat registered this connection, so the broker now proxies the
    // request to it; this test never answers, so the 5s proxy timeout applies.
    assert_eq!(response.code, response_code::SYSTEM_ERROR);
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("did not answer GET_CONSUMER_RUNNING_INFO"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pull_message_respects_the_requested_queue() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-pull-queue-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 2);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Only queue 1 receives a message.
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    send.put_ext("producerGroup", "pull-producer");
    send.put_ext("topic", "pull-queue-topic");
    send.put_ext("queueId", "1");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"queue-one-body");
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    let pull = |queue_id: i32, opaque: i32| {
        let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, opaque);
        pull.put_ext("consumerGroup", "pull-consumer");
        pull.put_ext("topic", "pull-queue-topic");
        pull.put_ext("queueId", queue_id.to_string());
        pull.put_ext("queueOffset", "0");
        pull.put_ext("maxMsgNums", "32");
        pull.put_ext("sysFlag", "0");
        pull.put_ext("commitOffset", "0");
        pull.put_ext("suspendTimeoutMillis", "1000");
        pull.put_ext("subscription", "*");
        pull.put_ext("subVersion", "1");
        pull.put_ext("expressionType", "TAG");
        pull
    };

    // Queue 0 is empty: the broker must say PULL_NOT_FOUND instead of serving
    // queue 1's message.
    let empty = call(&mut stream, pull(0, 2));
    assert_eq!(
        empty.code,
        response_code::PULL_NOT_FOUND,
        "queue 0 must be empty: {empty:?}"
    );
    let found = call(&mut stream, pull(1, 3));
    assert_eq!(found.code, response_code::SUCCESS, "queue 1: {found:?}");
    assert!(!found.body.is_empty(), "queue 1 should return the message");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stats_report_real_tps_after_send_and_pull() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-stats-tps-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "stats-producer");
        send.put_ext("topic", "stats-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"stats-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut stats = RemotingCommand::request(request_code::VIEW_BROKER_STATS_DATA, 10);
    stats.put_ext("statsName", "SEND_NUMS");
    stats.put_ext("statsKey", "stats-topic");
    let response = call(&mut stream, stats);
    assert_eq!(response.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("stats json");
    let tps = body["statsMinute"]["tps"].as_f64().unwrap_or(0.0);
    assert!(tps > 0.0, "send tps must be real: {body}");
    assert!(
        body["statsMinute"]["avgpt"].is_number(),
        "avgpt is sampled: {body}"
    );

    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 20);
    pull.put_ext("consumerGroup", "stats-group");
    pull.put_ext("topic", "stats-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "10");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "0");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    let pulled = call(&mut stream, pull);
    assert_eq!(pulled.code, response_code::SUCCESS, "pull: {pulled:?}");

    // Register the consumer group's offset so 317 lists it.
    let mut commit = RemotingCommand::request(request_code::UPDATE_CONSUMER_OFFSET, 25);
    commit.put_ext("consumerGroup", "stats-group");
    commit.put_ext("topic", "stats-topic");
    commit.put_ext("queueId", "0");
    commit.put_ext("commitOffset", "0");
    assert_eq!(call(&mut stream, commit).code, response_code::SUCCESS);

    let mut consume = RemotingCommand::request(request_code::GET_BROKER_CONSUME_STATS, 30);
    consume.put_ext("consumerGroup", "stats-group");
    let response = call(&mut stream, consume);
    assert_eq!(response.code, response_code::SUCCESS);
    let body: serde_json::Value =
        serde_json::from_slice(&response.body).expect("consume stats json");
    let list = body["consumeStatsList"].as_array().expect("stats list");
    let any_tps = list.iter().any(|entry| {
        entry
            .as_object()
            .map(|map| {
                map.values().any(|stats| {
                    stats
                        .as_array()
                        .map(|rows| {
                            rows.iter()
                                .any(|row| row["consumeTps"].as_f64().unwrap_or(0.0) > 0.0)
                        })
                        .unwrap_or(false)
                })
            })
            .unwrap_or(false)
    });
    assert!(any_tps, "consume tps must be real: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn management_codes_added_by_r706_respond() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-mgmt-r706-{}-{}",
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

    // 25 UPDATE_BROKER_CONFIG: accepted at runtime.
    let updated = call(&mut stream, RemotingCommand::request(25, 1));
    assert_eq!(updated.code, response_code::SUCCESS, "{updated:?}");
    assert!(updated
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("accepted"));

    // 43 GET_ALL_CONSUMER_OFFSET: JSON map (empty or filled).
    let mut commit = RemotingCommand::request(request_code::UPDATE_CONSUMER_OFFSET, 2);
    commit.put_ext("consumerGroup", "mgmt-group");
    commit.put_ext("topic", "mgmt-topic");
    commit.put_ext("queueId", "0");
    commit.put_ext("commitOffset", "7");
    assert_eq!(call(&mut stream, commit).code, response_code::SUCCESS);
    let offsets = call(&mut stream, RemotingCommand::request(43, 3));
    assert_eq!(offsets.code, response_code::SUCCESS, "{offsets:?}");
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets json");
    assert_eq!(body["mgmt-group"]["mgmt-topic@0"].as_i64(), Some(7));

    // 306 CLEAN_EXPIRED_CONSUMEQUEUE: success with a released-bytes remark.
    let cleaned = call(&mut stream, RemotingCommand::request(306, 4));
    assert_eq!(cleaned.code, response_code::SUCCESS, "{cleaned:?}");

    // 308 QUERY_CORRECTION_OFFSET: zero offset.
    let corrected = call(&mut stream, RemotingCommand::request(308, 5));
    assert_eq!(corrected.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&corrected.body).expect("correction");
    assert_eq!(body["offset"].as_i64(), Some(0));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn topic_stats_table_reports_put_counts() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-topic-stats-202-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "stats202-producer");
        send.put_ext("topic", "stats202-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"stats-202-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let stats = call(&mut stream, RemotingCommand::request(202, 10));
    assert_eq!(stats.code, response_code::SUCCESS, "{stats:?}");
    let body = String::from_utf8(stats.body.to_vec()).expect("utf8 body");
    assert!(
        body.contains("\"queueId\":0,\"topic\":\"stats202-topic\""),
        "body: {body}"
    );
    assert!(body.contains("\"maxOffset\":2"), "body: {body}");
    assert!(body.contains("\"minOffset\":0"), "body: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn topic_stats_table_reports_get_counts() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-topic-get-202-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "stats202-get");
        send.put_ext("topic", "stats202-get-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"get-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 10);
    pull.put_ext("consumerGroup", "stats202-get-group");
    pull.put_ext("topic", "stats202-get-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "10");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "0");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    let pulled = call(&mut stream, pull);
    assert_eq!(pulled.code, response_code::SUCCESS, "pull: {pulled:?}");

    let stats = call(&mut stream, RemotingCommand::request(202, 20));
    assert_eq!(stats.code, response_code::SUCCESS);
    let body = String::from_utf8(stats.body.to_vec()).expect("utf8 body");
    assert!(
        body.contains("\"topic\":\"stats202-get-topic\""),
        "body: {body}"
    );
    assert!(body.contains("\"maxOffset\":2"), "body: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn r709_management_codes_respond() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-mgmt-r709-{}-{}",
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

    for code in [209, 210] {
        let response = call(&mut stream, RemotingCommand::request(code, code));
        assert_eq!(
            response.code,
            response_code::SUCCESS,
            "code {code}: {response:?}"
        );
    }

    let mut who = RemotingCommand::request(214, 214);
    who.put_ext("consumerGroup", "who-group");
    let response = call(&mut stream, who);
    assert_eq!(response.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("who json");
    assert!(body["consumerIdList"].is_array());

    let kv = call(&mut stream, RemotingCommand::request(219, 219));
    assert_eq!(kv.code, response_code::SUCCESS);
    assert_eq!(kv.body.as_ref(), b"{}");

    for code in [311, 312, 313] {
        let response = call(&mut stream, RemotingCommand::request(code, code));
        assert_eq!(response.code, response_code::SUCCESS, "code {code}");
        let body: serde_json::Value = serde_json::from_slice(&response.body).expect("unit json");
        assert_eq!(body["topicList"].as_array().map(|v| v.len()), Some(0));
    }

    // 205 flips the broker read-only; keep it last.
    let wipe = call(&mut stream, RemotingCommand::request(205, 205));
    assert_eq!(wipe.code, response_code::SUCCESS, "{wipe:?}");
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 300);
    send.put_ext("producerGroup", "after-wipe");
    send.put_ext("topic", "after-wipe-topic");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"body");
    assert_ne!(
        call(&mut stream, send).code,
        response_code::SUCCESS,
        "writes must be rejected after 205"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn clone_group_offset_copies_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-clone-offsets-{}-{}",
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

    let mut commit = RemotingCommand::request(request_code::UPDATE_CONSUMER_OFFSET, 1);
    commit.put_ext("consumerGroup", "clone-src");
    commit.put_ext("topic", "clone-topic");
    commit.put_ext("queueId", "0");
    commit.put_ext("commitOffset", "9");
    assert_eq!(call(&mut stream, commit).code, response_code::SUCCESS);

    let mut clone = RemotingCommand::request(314, 2);
    clone.put_ext("srcGroup", "clone-src");
    clone.put_ext("destGroup", "clone-dst");
    clone.put_ext("topic", "clone-topic");
    let cloned = call(&mut stream, clone);
    assert_eq!(cloned.code, response_code::SUCCESS, "{cloned:?}");
    assert!(cloned
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("cloned 1 offsets"));

    let offsets = call(&mut stream, RemotingCommand::request(43, 3));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["clone-src"]["clone-topic@0"].as_i64(), Some(9));
    assert_eq!(body["clone-dst"]["clone-topic@0"].as_i64(), Some(9));

    // 302: filter class registration is accepted.
    let filter = call(&mut stream, RemotingCommand::request(302, 4));
    assert_eq!(filter.code, response_code::SUCCESS, "{filter:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_topic_consume_by_who_lists_groups() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-who-300-{}-{}",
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
        "clientID": "who-client",
        "consumerDataSet": [{
            "groupName": "who-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": [{
                "topic": "who-topic",
                "subString": "*",
                "expressionType": "TAG"
            }]
        }]
    });
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    beat.put_ext("clientID", "who-client");
    beat.body = bytes::Bytes::from(body.to_string());
    assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);

    let mut query = RemotingCommand::request(300, 2);
    query.put_ext("topic", "who-topic");
    let response = call(&mut stream, query);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("who json");
    let groups = body["groupList"].as_array().expect("groupList");
    assert!(
        groups.iter().any(|group| group == "who-group"),
        "groups: {groups:?}"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stats_sum_uses_window_counts() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-stats-sum-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "sum-producer");
        send.put_ext("topic", "sum-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"sum-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut send_stats = RemotingCommand::request(request_code::VIEW_BROKER_STATS_DATA, 10);
    send_stats.put_ext("statsName", "SEND_NUMS");
    send_stats.put_ext("statsKey", "sum-topic");
    let response = call(&mut stream, send_stats);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("send stats");
    assert_eq!(body["statsMinute"]["sum"].as_i64(), Some(2));

    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 20);
    pull.put_ext("consumerGroup", "sum-group");
    pull.put_ext("topic", "sum-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "1");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "0");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    assert_eq!(call(&mut stream, pull).code, response_code::SUCCESS);

    let mut consume_stats = RemotingCommand::request(request_code::VIEW_BROKER_STATS_DATA, 30);
    consume_stats.put_ext("statsName", "CONSUME_NUMS");
    consume_stats.put_ext("statsKey", "sum-topic");
    let response = call(&mut stream, consume_stats);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("consume stats");
    assert_eq!(body["statsMinute"]["sum"].as_i64(), Some(1));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invoke_broker_to_reset_offset() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset-offset-222-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "reset-producer");
        send.put_ext("topic", "reset-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"reset-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }
    let mut reset = RemotingCommand::request(222, 1);
    reset.put_ext("group", "reset-group");
    reset.put_ext("topic", "reset-topic");
    reset.put_ext("timestamp", "0");
    let response = call(&mut stream, reset);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");

    // 4.9.8 admin decodes ResetOffsetBody from the response; a missing body makes
    // the client throw even on SUCCESS.
    let body = String::from_utf8(response.body.to_vec()).expect("utf8 reset body");
    assert!(body.starts_with("{\"offsetTable\":{{"), "body: {body}");
    assert!(body.contains("\"topic\":\"reset-topic\""), "body: {body}");
    assert!(body.contains("\"queueId\":0"), "body: {body}");

    let offsets = call(&mut stream, RemotingCommand::request(43, 2));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["reset-group"]["reset-topic@0"].as_i64(), Some(0));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broker_kv_roundtrip() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-kv-{}-{}",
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

    let mut put = RemotingCommand::request(100, 1);
    put.put_ext("namespace", "kv-ns");
    put.put_ext("key", "kv-key");
    put.put_ext("value", "kv-value");
    assert_eq!(call(&mut stream, put).code, response_code::SUCCESS);

    let mut get = RemotingCommand::request(101, 2);
    get.put_ext("namespace", "kv-ns");
    get.put_ext("key", "kv-key");
    let response = call(&mut stream, get);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("kv json");
    assert_eq!(body["value"].as_str(), Some("kv-value"));

    let mut list = RemotingCommand::request(219, 3);
    list.put_ext("namespace", "kv-ns");
    let response = call(&mut stream, list);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("kv list");
    assert_eq!(body["kv-key"].as_str(), Some("kv-value"));

    let mut delete = RemotingCommand::request(102, 4);
    delete.put_ext("namespace", "kv-ns");
    delete.put_ext("key", "kv-key");
    assert_eq!(call(&mut stream, delete).code, response_code::SUCCESS);

    let mut get_again = RemotingCommand::request(101, 5);
    get_again.put_ext("namespace", "kv-ns");
    get_again.put_ext("key", "kv-key");
    assert_eq!(
        call(&mut stream, get_again).code,
        response_code::SYSTEM_ERROR
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reset_consumer_client_offset() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset-220-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 2);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut reset = RemotingCommand::request(220, 1);
    reset.put_ext("consumerGroup", "reset220-group");
    reset.put_ext("topic", "reset220-topic");
    reset.put_ext("queueId", "0");
    reset.put_ext("resetOffset", "5");
    let response = call(&mut stream, reset);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("reset reset220-group"));

    let offsets = call(&mut stream, RemotingCommand::request(43, 2));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["reset220-group"]["reset220-topic@0"].as_i64(), Some(5));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reset_offset_parameter_validation() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset-bounds-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 2);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // 220 without a group/topic is rejected.
    let response = call(&mut stream, RemotingCommand::request(220, 1));
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("required"));

    // 220 with queueId=-1 resets every queue.
    let mut reset_all = RemotingCommand::request(220, 2);
    reset_all.put_ext("consumerGroup", "all-group");
    reset_all.put_ext("topic", "all-topic");
    reset_all.put_ext("queueId", "-1");
    reset_all.put_ext("resetOffset", "3");
    assert_eq!(call(&mut stream, reset_all).code, response_code::SUCCESS);
    let offsets = call(&mut stream, RemotingCommand::request(43, 3));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["all-group"]["all-topic@0"].as_i64(), Some(3));
    assert_eq!(body["all-group"]["all-topic@1"].as_i64(), Some(3));

    // 222 without group/topic is rejected (4.9.8 ResetOffsetRequestHeader).
    let response = call(&mut stream, RemotingCommand::request(222, 4));
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("required"));

    // A valid 222 resets every queue to the timestamp position.
    let mut reset = RemotingCommand::request(222, 5);
    reset.put_ext("group", "bad-group");
    reset.put_ext("topic", "bad-topic");
    reset.put_ext("timestamp", "0");
    let response = call(&mut stream, reset);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn check_client_config_and_query_bounds() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-check46-{}-{}",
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

    // 46 CHECK_CLIENT_CONFIG answers "true" (client config is current).
    let response = call(&mut stream, RemotingCommand::request(46, 1));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert_eq!(response.body.as_ref(), b"true");

    // 321 QUERY_CONSUME_QUEUE rejects an out-of-range queue id.
    let mut query = RemotingCommand::request(321, 2);
    query.put_ext("topic", "query-topic");
    query.put_ext("queueId", "-1");
    query.put_ext("index", "0");
    query.put_ext("count", "10");
    let response = call(&mut stream, query);
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn acl_info_without_acl_returns_empty() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-empty-{}-{}",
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

    // Without --acl-file the broker answers 52 with an empty account list.
    let response = call(&mut stream, RemotingCommand::request(52, 1));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("acl json");
    assert_eq!(body["accounts"].as_array().map(|v| v.len()), Some(0));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn runtime_info_reports_real_counters() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-runtime28-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "runtime-producer");
        send.put_ext("topic", "runtime-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"runtime-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    // Pull one message so the consumed-side counters become non-zero.
    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 5);
    pull.put_ext("consumerGroup", "runtime-group");
    pull.put_ext("topic", "runtime-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "1");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "0");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    assert_eq!(call(&mut stream, pull).code, response_code::SUCCESS);

    let response = call(&mut stream, RemotingCommand::request(28, 9));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("runtime json");
    let table = &body["table"];
    assert_eq!(table["msgPutTotalTodayNow"].as_str(), Some("2"));
    let earliest: i64 = table["earliestMessageTimeStamp"]
        .as_str()
        .expect("earliest timestamp")
        .parse()
        .expect("timestamp number");
    assert!(earliest > 0, "earliest: {earliest}");
    assert_eq!(table["msgGetTotalTodayNow"].as_str(), Some("1"));
    let tps = table["putTps"].as_str().expect("putTps");
    assert_eq!(tps.split(' ').count(), 3, "tps: {tps}");
    let ratio: f64 = table["commitLogDiskRatio"]
        .as_str()
        .expect("disk ratio")
        .parse()
        .expect("ratio number");
    #[cfg(unix)]
    assert!(ratio > 0.0, "disk ratio: {ratio}");
    #[cfg(windows)]
    let _ = ratio;
    let capacity = table["commitLogDirCapacity"]
        .as_str()
        .expect("commitLogDirCapacity");
    assert!(capacity.contains("Total :"), "capacity: {capacity}");
    assert!(capacity.contains("Free :"), "capacity: {capacity}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn broker_config_update_is_visible_in_get() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-config25-{}-{}",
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

    let mut update = RemotingCommand::request(25, 1);
    update.body =
        bytes::Bytes::from_static(b"enableDetailStat=true\nflushDiskType=SYNC_FLUSH\n# comment\n");
    let response = call(&mut stream, update);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("applied 2 runtime config"));

    let response = call(&mut stream, RemotingCommand::request(26, 2));
    let body = String::from_utf8_lossy(&response.body);
    assert!(body.contains("enableDetailStat=true"), "body: {body}");
    assert!(body.contains("flushDiskType=SYNC_FLUSH"), "body: {body}");
    assert!(body.contains("brokerName=broker-a"), "body: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pull_commit_offset_updates_consumer_offset() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-pull-commit-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "commit-producer");
        send.put_ext("topic", "commit-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"commit-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    // Pull with a piggybacked commit offset (the clustered-consumer fast path).
    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 10);
    pull.put_ext("consumerGroup", "commit-group");
    pull.put_ext("topic", "commit-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "1");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "2");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    assert_eq!(call(&mut stream, pull).code, response_code::SUCCESS);

    let mut query = RemotingCommand::request(request_code::QUERY_CONSUMER_OFFSET, 11);
    query.put_ext("consumerGroup", "commit-group");
    query.put_ext("topic", "commit-topic");
    query.put_ext("queueId", "0");
    let response = call(&mut stream, query);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let offset = response
        .ext_fields
        .as_ref()
        .and_then(|fields| fields.get("offset"))
        .cloned()
        .unwrap_or_default();
    assert_eq!(offset, "2", "offset: {offset:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_consume_time_span_reports_queue_times() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-timespan-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "span-producer");
        send.put_ext("topic", "span-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"span-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut commit = RemotingCommand::request(request_code::UPDATE_CONSUMER_OFFSET, 10);
    commit.put_ext("consumerGroup", "span-group");
    commit.put_ext("topic", "span-topic");
    commit.put_ext("queueId", "0");
    commit.put_ext("commitOffset", "1");
    assert_eq!(call(&mut stream, commit).code, response_code::SUCCESS);

    let mut span = RemotingCommand::request(303, 11);
    span.put_ext("topic", "span-topic");
    span.put_ext("group", "span-group");
    let response = call(&mut stream, span);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("span json");
    let spans = body["consumeTimeSpanSet"].as_array().expect("spans");
    assert!(!spans.is_empty());
    let first = &spans[0];
    assert_eq!(first["messageQueue"]["queueId"].as_i64(), Some(0));
    assert!(first["maxTimeStamp"].as_i64().unwrap_or(0) > 0);
    assert!(first["consumeTimeStamp"].as_i64().unwrap_or(0) > 0);
    assert!(first["delayTime"].as_i64().unwrap_or(-1) >= 0);

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delay_offset_table_lists_levels() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-delay45-{}-{}",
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

    let response = call(&mut stream, RemotingCommand::request(45, 1));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("delay json");
    let table = body["offsetTable"].as_object().expect("offsetTable");
    assert_eq!(table.len(), 18, "levels: {}", table.len());
    assert!(table.contains_key("1"));
    assert!(table.contains_key("18"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn trigger_delete_files_runs_cleanup() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-trigger27-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "trigger-producer");
        send.put_ext("topic", "trigger-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"trigger-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let response = call(&mut stream, RemotingCommand::request(27, 10));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("released"));

    // Recent messages stay readable: the cleanup only trims expired segments.
    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 11);
    pull.put_ext("consumerGroup", "trigger-group");
    pull.put_ext("topic", "trigger-topic");
    pull.put_ext("queueId", "0");
    pull.put_ext("queueOffset", "0");
    pull.put_ext("maxMsgNums", "2");
    pull.put_ext("sysFlag", "0");
    pull.put_ext("commitOffset", "0");
    pull.put_ext("suspendTimeoutMillis", "0");
    pull.put_ext("subscription", "*");
    pull.put_ext("subVersion", "1");
    pull.put_ext("expressionType", "TAG");
    let response = call(&mut stream, pull);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reset_offset_by_timestamp() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset-ts-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "ts-producer");
        send.put_ext("topic", "ts-reset-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"ts-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    // i64::MAX resolves past the end: the queue offset becomes the max offset.
    let mut reset = RemotingCommand::request(220, 10);
    reset.put_ext("consumerGroup", "ts-group");
    reset.put_ext("topic", "ts-reset-topic");
    reset.put_ext("queueId", "0");
    reset.put_ext("timestamp", i64::MAX.to_string());
    let response = call(&mut stream, reset);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("timestamp"));

    let offsets = call(&mut stream, RemotingCommand::request(43, 11));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["ts-group"]["ts-reset-topic@0"].as_i64(), Some(2));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn query_broker_offset_matches_max() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-query13-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "q13-producer");
        send.put_ext("topic", "q13-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"q13-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut query = RemotingCommand::request(13, 9);
    query.put_ext("topic", "q13-topic");
    query.put_ext("queueId", "0");
    let response = call(&mut stream, query);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let offset = response
        .ext_fields
        .as_ref()
        .and_then(|fields| fields.get("offset"))
        .cloned()
        .unwrap_or_default();
    assert_eq!(offset, "2", "offset: {offset:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn get_all_subscription_groups_lists_created_group() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-group201-{}-{}",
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

    let mut create = RemotingCommand::request(200, 1);
    create.put_ext("groupName", "sg-201");
    create.put_ext("consumeEnable", "true");
    create.put_ext("consumeBroadcastEnable", "true");
    create.put_ext("retryQueueNums", "1");
    create.put_ext("brokerId", "0");
    create.put_ext("whichBrokerWhenConsumeSlowly", "1");
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    let response = call(&mut stream, RemotingCommand::request(201, 2));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("groups json");
    assert!(
        body["subscriptionGroupTable"].get("sg-201").is_some(),
        "body: {body}"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reset_consumer_offset_in_broker_by_time() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset212-{}-{}",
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

    for seq in 0..2 {
        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
        send.put_ext("producerGroup", "r212-producer");
        send.put_ext("topic", "r212-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"r212-body");
        assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);
    }

    let mut reset = RemotingCommand::request(212, 10);
    reset.put_ext("groupName", "r212-group");
    reset.put_ext("topic", "r212-topic");
    reset.put_ext("timestamp", i64::MAX.to_string());
    let response = call(&mut stream, reset);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("timestamp"));

    let offsets = call(&mut stream, RemotingCommand::request(43, 11));
    let body: serde_json::Value = serde_json::from_slice(&offsets.body).expect("offsets");
    assert_eq!(body["r212-group"]["r212-topic@0"].as_i64(), Some(2));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn clean_unused_topic_removes_empty_topics() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-clean316-{}-{}",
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

    let mut create = RemotingCommand::request(17, 1);
    create.put_ext("topic", "unused-316");
    create.put_ext("defaultTopicQueueNums", "1");
    create.body = bytes::Bytes::from_static(
        br#"{"topicName":"unused-316","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false}"#,
    );
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 2);
    send.put_ext("producerGroup", "clean316-producer");
    send.put_ext("topic", "used-316");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"used-body");
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    let response = call(&mut stream, RemotingCommand::request(316, 3));
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("unused topic"));

    let topics = call(&mut stream, RemotingCommand::request(21, 4));
    let body: serde_json::Value = serde_json::from_slice(&topics.body).expect("topics json");
    let table = body["topicConfigTable"].as_object().expect("table");
    assert!(table.get("unused-316").is_none(), "unused topic remained");
    assert!(table.get("used-316").is_some(), "used topic was removed");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn producer_connection_list_code() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-producer-conn-{}-{}",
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

    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    let body = serde_json::json!({
        "clientID": "producer-conn-client",
        "producerDataSet": [{ "groupName": "producer-conn-group" }]
    });
    beat.body = bytes::Bytes::from(body.to_string());
    assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);

    // 204 GET_PRODUCER_CONNECTION_LIST
    let mut list = RemotingCommand::request(request_code::GET_PRODUCER_CONNECTION_LIST, 2);
    list.put_ext("producerGroup", "producer-conn-group");
    let response = call(&mut stream, list);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    let connections = json
        .get("connectionSet")
        .and_then(|value| value.as_array())
        .expect("connectionSet");
    assert!(
        connections
            .iter()
            .any(|entry| entry.get("clientId") == Some(&serde_json::json!("producer-conn-client"))),
        "connections: {connections:?}"
    );
    assert!(
        connections
            .iter()
            .all(|entry| entry.get("language").and_then(|value| value.as_str()) == Some("JAVA")),
        "language: {connections:?}"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn topic_stats_uses_rocketmq_offset_table_shape() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-stats-wire-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir, 2);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut create = RemotingCommand::request(17, 1);
    create.put_ext("topic", "stats-wire-topic");
    create.put_ext("perm", "6");
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    let mut stats = RemotingCommand::request(202, 2);
    stats.put_ext("topic", "stats-wire-topic");
    let response = call(&mut stream, stats);
    assert_eq!(response.code, response_code::SUCCESS);
    let body = String::from_utf8(response.body.to_vec()).expect("utf8 body");
    assert!(
        body.starts_with("{\"offsetTable\":{{\"brokerName\":"),
        "body: {body}"
    );
    assert!(body.contains("\"maxOffset\":0"), "body: {body}");
    assert!(body.contains("\"minOffset\":0"), "body: {body}");

    // 300 QUERY_TOPIC_CONSUME_BY_WHO wraps the groups in GroupList.
    let mut who = RemotingCommand::request(300, 3);
    who.put_ext("topic", "stats-wire-topic");
    let response = call(&mut stream, who);
    assert_eq!(response.code, response_code::SUCCESS);
    let json = body_json(&response);
    assert!(
        json.get("groupList")
            .and_then(|value| value.as_array())
            .is_some(),
        "body: {json}"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
