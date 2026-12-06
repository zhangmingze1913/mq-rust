//! R625 (G11): real `LOCK_BATCH_MQ`. Locks are keyed by (topic, queueId) and
//! held by a clientId until unlocked or expired, so two consumers competing for
//! the same queue cannot both win.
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

fn start(dir: &std::path::Path) -> (Broker, u16) {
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
            .arg("2")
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

fn connect(port: u16) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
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
            // Code 40 notifications arrive unsolicited; skip until our response.
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}

fn mq_set(queues: &[i64]) -> serde_json::Value {
    serde_json::json!(queues
        .iter()
        .map(|queue_id| serde_json::json!({
            "topic": "lock-topic",
            "brokerName": "broker-a",
            "queueId": queue_id,
        }))
        .collect::<Vec<_>>())
}

fn heartbeat(stream: &mut TcpStream, client_id: &str) {
    let body = serde_json::json!({
        "clientID": client_id,
        "consumerDataSet": [{
            "groupName": "lock-group",
            "messageModel": "CLUSTERING",
            "consumeType": "CONSUME_PASSIVELY",
            "subscriptionDataSet": [{
                "topic": "lock-topic",
                "subString": "*",
                "expressionType": "TAG",
                "classFilterMode": false,
                "tagsSet": [],
                "codeSet": [],
                "subVersion": 1
            }]
        }]
    });
    let mut cmd = RemotingCommand::request(request_code::HEART_BEAT, 9);
    cmd.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "heartbeat failed: {:?}", resp.remark);
}

fn lock(stream: &mut TcpStream, client_id: &str, queues: &[i64]) -> usize {
    let body = serde_json::json!({
        "consumerGroup": "lock-group",
        "clientId": client_id,
        "mqSet": mq_set(queues),
    });
    let mut cmd = RemotingCommand::request(request_code::LOCK_BATCH_MQ, 1);
    cmd.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "lock failed: {:?}", resp.remark);
    let value: serde_json::Value = serde_json::from_slice(&resp.body).expect("lock response json");
    value
        .get("lockOKMQSet")
        .and_then(|set| set.as_array())
        .map(|set| set.len())
        .unwrap_or(0)
}

fn unlock(stream: &mut TcpStream, client_id: &str, queues: &[i64]) {
    let body = serde_json::json!({
        "consumerGroup": "lock-group",
        "clientId": client_id,
        "mqSet": mq_set(queues),
    });
    let mut cmd = RemotingCommand::request(request_code::UNLOCK_BATCH_MQ, 2);
    cmd.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "unlock failed: {:?}", resp.remark);
}

#[test]
fn batch_lock_is_exclusive_per_queue() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-rebalance-lock-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut client_a = connect(port);
    let mut client_b = connect(port);

    assert_eq!(lock(&mut client_a, "client-a", &[0]), 1, "A locks queue 0");
    assert_eq!(
        lock(&mut client_b, "client-b", &[0]),
        0,
        "B must not get queue 0 while A holds it"
    );
    assert_eq!(lock(&mut client_b, "client-b", &[1]), 1, "B locks queue 1");

    unlock(&mut client_a, "client-a", &[0]);
    assert_eq!(
        lock(&mut client_b, "client-b", &[0]),
        1,
        "B gets queue 0 after A unlocks"
    );
    assert_eq!(
        lock(&mut client_a, "client-a", &[0]),
        0,
        "A must not get queue 0 back while B holds it"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn disconnect_releases_client_locks() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lock-drop-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut client_a = connect(port);
    let mut client_b = connect(port);
    heartbeat(&mut client_a, "client-a");
    heartbeat(&mut client_b, "client-b");

    assert_eq!(lock(&mut client_a, "client-a", &[0]), 1);
    assert_eq!(lock(&mut client_b, "client-b", &[0]), 0);

    // Dropping A's socket must release its lock immediately (not after the TTL).
    drop(client_a);
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        if lock(&mut client_b, "client-b", &[0]) == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            std::time::Instant::now() < deadline,
            "lock was not released on disconnect"
        );
    }

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
