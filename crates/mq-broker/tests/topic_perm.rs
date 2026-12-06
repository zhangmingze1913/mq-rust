//! R799: per-topic permission bits, read-only rejection and ADD_WRITE_PERM.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        // Keep the directory so a restart test can reuse the same store.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn start(dir: &std::path::Path) -> (Broker, u16) {
    for _ in 0..5 {
        let port = free_port();
        let admin = free_port();
        let metrics = free_port();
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
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{admin}"))
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{metrics}"))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        let mut broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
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

fn send(seq: i32) -> RemotingCommand {
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, seq);
    send.put_ext("producerGroup", "perm-producer");
    send.put_ext("topic", "perm-topic");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"perm-body");
    send
}

#[test]
fn read_only_topic_rejects_writes_until_write_perm_is_added() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-perm327-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Create the topic as read-only (perm 4).
    let mut create = RemotingCommand::request(17, 1);
    create.put_ext("topic", "perm-topic");
    create.put_ext("perm", "4");
    create.body = bytes::Bytes::from_static(
        br#"{"topicName":"perm-topic","readQueueNums":1,"writeQueueNums":1,"perm":4,"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false}"#,
    );
    assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);

    // The write is rejected and the topic is reported with perm 4.
    assert_eq!(
        call(&mut stream, send(2)).code,
        response_code::NO_PERMISSION
    );
    let config = call(&mut stream, RemotingCommand::request(21, 3));
    let body: serde_json::Value = serde_json::from_slice(&config.body).expect("topics json");
    assert_eq!(
        body["topicConfigTable"]["perm-topic"]["perm"].as_u64(),
        Some(4)
    );

    // 327 adds WRITE; the retry succeeds and perm becomes 6.
    let mut add = RemotingCommand::request(request_code::ADD_WRITE_PERM_OF_BROKER, 4);
    add.put_ext("topic", "perm-topic");
    let response = call(&mut stream, add);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert_eq!(
        response
            .ext_fields
            .as_ref()
            .and_then(|fields| fields.get("addTopicCount"))
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(call(&mut stream, send(5)).code, response_code::SUCCESS);
    let config = call(&mut stream, RemotingCommand::request(21, 6));
    let body: serde_json::Value = serde_json::from_slice(&config.body).expect("topics json");
    assert_eq!(
        body["topicConfigTable"]["perm-topic"]["perm"].as_u64(),
        Some(6)
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn topic_permission_survives_restart() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-perm-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    {
        let (broker, port) = start(&dir);
        let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut create = RemotingCommand::request(17, 1);
        create.put_ext("topic", "perm-topic");
        create.put_ext("perm", "4");
        assert_eq!(call(&mut stream, create).code, response_code::SUCCESS);
        drop(stream);
        drop(broker);
    }

    // Restart on the same store: the read-only bit must still be present.
    let (broker, port) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(
        call(&mut stream, send(2)).code,
        response_code::NO_PERMISSION,
        "permission should survive a restart"
    );
    let config = call(&mut stream, RemotingCommand::request(21, 3));
    let body: serde_json::Value = serde_json::from_slice(&config.body).expect("topics json");
    assert_eq!(
        body["topicConfigTable"]["perm-topic"]["perm"].as_u64(),
        Some(4)
    );

    drop(stream);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
