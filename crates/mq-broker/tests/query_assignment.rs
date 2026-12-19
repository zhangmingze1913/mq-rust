//! QUERY_ASSIGNMENT (400): default PULL mode returns all topic queues; POP mode
//! returns one queueId=-1 assignment.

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
            .arg("4")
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
    assert_eq!(assignments.len(), 4, "{body}");
    let ids: Vec<i64> = assignments
        .iter()
        .map(|assignment| assignment["messageQueue"]["queueId"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![0, 1, 2, 3]);
    assert_eq!(assignments[0]["messageQueue"]["topic"], "assign-topic");
    assert_eq!(assignments[0]["messageQueue"]["brokerName"], "broker-a");
    assert_eq!(assignments[0]["mode"], "PULL");

    let mut create = RemotingCommand::request(17, 3);
    create.put_ext("topic", "assign-topic");
    create.put_ext("perm", "6");
    create.body = br#"{"topicName":"assign-topic","readQueueNums":4,"writeQueueNums":4,"perm":6}"#
        .to_vec()
        .into();
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    // Per-topic readQueueNums/writeQueueNums are persisted and used by
    // QueryAssignment instead of the broker-level queue count.
    let mut small = RemotingCommand::request(17, 31);
    small.put_ext("topic", "assign-small-topic");
    small.put_ext("perm", "6");
    small.body = br#"{"topicName":"assign-small-topic","readQueueNums":2,"writeQueueNums":3,"perm":6}"#
        .to_vec()
        .into();
    assert_eq!(call(&mut stream, small).code, response_code::SUCCESS);
    let mut small_assignment = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, 32);
    small_assignment.body =
        br#"{"topic":"assign-small-topic","consumerGroup":"g","clientId":"c","messageModel":"CLUSTERING"}"#
            .to_vec()
            .into();
    let small_reply = call(&mut stream, small_assignment);
    assert_eq!(small_reply.code, response_code::SUCCESS);
    let small_body: serde_json::Value = serde_json::from_slice(&small_reply.body).unwrap();
    let small_ids: Vec<i64> = small_body["messageQueueAssignments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|assignment| assignment["messageQueue"]["queueId"].as_i64().unwrap())
        .collect();
    assert_eq!(small_ids, vec![0, 1], "{small_body}");
    let all = call(&mut stream, RemotingCommand::request(21, 33));
    let all_body: serde_json::Value = serde_json::from_slice(&all.body).unwrap();
    assert_eq!(
        all_body["topicConfigTable"]["assign-small-topic"]["readQueueNums"].as_i64(),
        Some(2)
    );
    assert_eq!(
        all_body["topicConfigTable"]["assign-small-topic"]["writeQueueNums"].as_i64(),
        Some(3)
    );

    let mut create_group = RemotingCommand::request(225, 30);
    create_group.body = br#"{"groupConfigList":[{"groupName":"g"}]}"#
        .to_vec()
        .into();
    assert_eq!(
        call(&mut stream, create_group).code,
        response_code::SUCCESS
    );

    let mut set_mode = RemotingCommand::request(request_code::SET_MESSAGE_REQUEST_MODE, 4);
    set_mode.body = br#"{"topic":"assign-topic","consumerGroup":"g","mode":"POP"}"#
        .to_vec()
        .into();
    assert_eq!(call(&mut stream, set_mode).code, response_code::SUCCESS);

    let mut pop = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, 5);
    pop.body = br#"{"topic":"assign-topic","consumerGroup":"g","clientId":"c","messageModel":"CLUSTERING"}"#
        .to_vec()
        .into();
    let pop_reply = call(&mut stream, pop);
    assert_eq!(pop_reply.code, response_code::SUCCESS);
    let pop_body: serde_json::Value = serde_json::from_slice(&pop_reply.body).unwrap();
    let pop_assignments = pop_body["messageQueueAssignments"].as_array().unwrap();
    assert_eq!(pop_assignments.len(), 1, "{pop_body}");
    assert_eq!(pop_assignments[0]["messageQueue"]["queueId"], -1);
    assert_eq!(pop_assignments[0]["mode"], "POP");

    // Two registered consumers split the four queues with strategy AVG.
    for (client_id, opaque) in [("cid-1", 6), ("cid-2", 7)] {
        let mut beat = RemotingCommand::request(request_code::HEART_BEAT, opaque);
        beat.put_ext("clientID", client_id);
        beat.body = serde_json::json!({
            "clientID": client_id,
            "consumerDataSet": [{
                "groupName": "g-lb",
                "consumeType": "CONSUME_PASSIVELY",
                "messageModel": "CLUSTERING",
                "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
                "subscriptionDataSet": [],
                "unitMode": false,
            }],
        })
        .to_string()
        .into_bytes()
        .into();
        assert_eq!(call(&mut stream, beat).code, response_code::SUCCESS);
    }
    for (client_id, opaque, expected) in [
        ("cid-1", 8, vec![0, 1]),
        ("cid-2", 9, vec![2, 3]),
    ] {
        let mut query = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, opaque);
        query.body = serde_json::json!({
            "topic": "assign-topic",
            "consumerGroup": "g-lb",
            "clientId": client_id,
            "messageModel": "CLUSTERING",
            "strategyName": "AVG",
        })
        .to_string()
        .into_bytes()
        .into();
        let reply = call(&mut stream, query);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let ids: Vec<i64> = body["messageQueueAssignments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|assignment| assignment["messageQueue"]["queueId"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, expected, "{body}");
    }

    // Register a third consumer and enable POP sharing of one neighbour.
    let mut third = RemotingCommand::request(request_code::HEART_BEAT, 10);
    third.put_ext("clientID", "cid-3");
    third.body = serde_json::json!({
        "clientID": "cid-3",
        "consumerDataSet": [{
            "groupName": "g-lb",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": [],
            "unitMode": false,
        }],
    })
    .to_string()
    .into_bytes()
    .into();
    assert_eq!(
        call(&mut stream, third).code,
        response_code::SUCCESS
    );

    let mut share_mode = RemotingCommand::request(request_code::SET_MESSAGE_REQUEST_MODE, 11);
    share_mode.body =
        br#"{"topic":"assign-topic","consumerGroup":"g-lb","mode":"POP","popShareQueueNum":1}"#
            .to_vec()
            .into();
    assert_eq!(
        call(&mut stream, share_mode).code,
        response_code::SUCCESS
    );
    for (client_id, opaque, expected) in [
        ("cid-1", 12, vec![0, 1, 2]),
        ("cid-2", 13, vec![2, 3]),
    ] {
        let mut query = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, opaque);
        query.body = serde_json::json!({
            "topic": "assign-topic",
            "consumerGroup": "g-lb",
            "clientId": client_id,
            "messageModel": "CLUSTERING",
            "strategyName": "AVG",
        })
        .to_string()
        .into_bytes()
        .into();
        let reply = call(&mut stream, query);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let ids: Vec<i64> = body["messageQueueAssignments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|assignment| assignment["messageQueue"]["queueId"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, expected, "{body}");
    }

    let mut retry = RemotingCommand::request(request_code::QUERY_ASSIGNMENT, 2);
    retry.body = br#"{"topic":"%RETRY%g","consumerGroup":"g","clientId":"c"}"#
        .to_vec()
        .into();
    let reply = call(&mut stream, retry);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["messageQueueAssignments"][0]["mode"], "PULL");
}
