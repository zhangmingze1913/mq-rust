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

fn start(dir: &std::path::Path, queues: i32) -> (Broker, u16) {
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
                return (broker, port);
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
