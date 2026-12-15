//! Batch admin requests (18/225/5002/5003) create/delete topics and groups.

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

fn request(code: i32, opaque: i32, body: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(code, opaque);
    cmd.body = body.as_bytes().to_vec().into();
    cmd
}

#[test]
fn batch_topic_and_group_admin() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-batch-admin-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let _broker = spawn(&dir, port);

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

    let reply = call(
        &mut stream,
        request(
            18,
            1,
            r#"{"topicConfigList":[{"topicName":"bt1","perm":6},{"topicName":"bt2","perm":6}]}"#,
        ),
    );
    assert_eq!(reply.code, response_code::SUCCESS);

    let reply = call(&mut stream, request(21, 2, ""));
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(body["topicConfigTable"].get("bt1").is_some(), "{body}");
    assert!(body["topicConfigTable"].get("bt2").is_some(), "{body}");

    let reply = call(
        &mut stream,
        request(5002, 3, r#"{"topicList":["bt1","bt2"]}"#),
    );
    assert_eq!(reply.code, response_code::SUCCESS);
    let reply = call(&mut stream, request(21, 4, ""));
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(body["topicConfigTable"].get("bt1").is_none(), "{body}");
    assert!(body["topicConfigTable"].get("bt2").is_none(), "{body}");

    let reply = call(
        &mut stream,
        request(225, 5, r#"{"groupConfigList":[{"groupName":"bg1"}]}"#),
    );
    assert_eq!(reply.code, response_code::SUCCESS);
    let reply = call(&mut stream, request(201, 6, ""));
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(
        body["subscriptionGroupTable"].get("bg1").is_some(),
        "{body}"
    );

    let reply = call(
        &mut stream,
        request(5003, 7, r#"{"groupNameList":["bg1"]}"#),
    );
    assert_eq!(reply.code, response_code::SUCCESS);
    let reply = call(&mut stream, request(201, 8, ""));
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(
        body["subscriptionGroupTable"].get("bg1").is_none(),
        "{body}"
    );

    // UPDATE_AND_CREATE_STATIC_TOPIC (513) stores the hostedQueues mapping and
    // QUERY_ASSIGNMENT (400) returns its logical queues.
    let mapping = r#"{"topic":"st1","hostedQueues":{"0":[{"brokerName":"broker-a","logicalQueueId":0,"physicalQueueId":0}],"1":[{"brokerName":"broker-a","logicalQueueId":1,"physicalQueueId":0}]}}"#;
    let mut cmd = request(513, 9, mapping);
    cmd.put_ext("topic", "st1");
    cmd.put_ext("perm", "6");
    let reply = call(&mut stream, cmd);
    assert_eq!(reply.code, response_code::SUCCESS);
    let reply = call(&mut stream, request(21, 10, ""));
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert!(body["topicConfigTable"].get("st1").is_some(), "{body}");
    let reply = call(&mut stream, request(400, 11, r#"{"topic":"st1"}"#));
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    let assignments = body["messageQueueAssignments"].as_array().unwrap();
    assert_eq!(assignments.len(), 2, "{body}");
    let mut ids: Vec<i64> = assignments
        .iter()
        .map(|a| a["messageQueue"]["queueId"].as_i64().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 1], "{body}");

    // The mapping survives a broker restart.
    drop(_broker);
    std::thread::sleep(Duration::from_secs(1));
    let _restarted = spawn(&dir, port);
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut restarted = None;
    while Instant::now() < deadline {
        if let Ok(connected) = TcpStream::connect(("127.0.0.1", port)) {
            restarted = Some(connected);
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut restarted = restarted.expect("restarted broker did not start");
    restarted
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let reply = call(&mut restarted, request(400, 12, r#"{"topic":"st1"}"#));
    assert_eq!(reply.code, response_code::SUCCESS);
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        body["messageQueueAssignments"].as_array().unwrap().len(),
        2,
        "{body}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
