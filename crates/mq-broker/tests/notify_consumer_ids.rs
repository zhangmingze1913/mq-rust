//! R626: NOTIFY_CONSUMER_IDS_CHANGED (40). When a consumer group's client set
//! changes, the broker pushes code 40 to the other members of the group.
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
            .arg("1")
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

struct Conn {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Conn {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self {
            stream,
            buffer: BytesMut::new(),
        }
    }

    fn send(&mut self, cmd: RemotingCommand) {
        self.stream.write_all(&cmd.encode().unwrap()).unwrap();
    }

    fn read(&mut self) -> RemotingCommand {
        let mut chunk = [0u8; 16 * 1024];
        loop {
            if let Some(frame) = decode_frame(&mut self.buffer).unwrap() {
                return RemotingCommand::decode(frame).unwrap();
            }
            let n = self.stream.read(&mut chunk).expect("read frame");
            assert!(n > 0, "broker closed the connection");
            self.buffer.extend_from_slice(&chunk[..n]);
        }
    }
}

fn heartbeat(client_id: &str) -> RemotingCommand {
    let body = serde_json::json!({
        "clientID": client_id,
        "consumerDataSet": [{
            "groupName": "notify-group",
            "messageModel": "CLUSTERING",
            "consumeType": "CONSUME_PASSIVELY",
            "subscriptionDataSet": [{
                "topic": "notify-topic",
                "subString": "*",
                "expressionType": "TAG",
                "classFilterMode": false,
                "tagsSet": [],
                "codeSet": [],
                "subVersion": 1
            }]
        }]
    });
    let mut cmd = RemotingCommand::request(request_code::HEART_BEAT, 1);
    cmd.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    cmd
}

#[test]
fn consumer_ids_change_is_pushed_to_group_members() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-notify-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut consumer_a = Conn::connect(port);
    let mut consumer_b = Conn::connect(port);

    // First consumer: registration alone must not notify anybody.
    consumer_a.send(heartbeat("client-a"));
    assert_eq!(consumer_a.read().code, 0);

    // Second consumer joins -> A receives NOTIFY_CONSUMER_IDS_CHANGED (40).
    consumer_b.send(heartbeat("client-b"));
    assert_eq!(consumer_b.read().code, 0);
    let notify = consumer_a.read();
    assert_eq!(
        notify.code,
        request_code::NOTIFY_CONSUMER_IDS_CHANGED,
        "expected code 40, got {}",
        notify.code
    );
    assert_eq!(notify.ext("consumerGroup"), Some("notify-group"));

    // B unregisters -> A is notified again.
    let mut unregister = RemotingCommand::request(request_code::UNREGISTER_CLIENT, 2);
    unregister.put_ext("clientID", "client-b");
    consumer_b.send(unregister);
    assert_eq!(consumer_b.read().code, 0);
    let notify = consumer_a.read();
    assert_eq!(notify.code, request_code::NOTIFY_CONSUMER_IDS_CHANGED);
    assert_eq!(notify.ext("consumerGroup"), Some("notify-group"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consumer_disconnect_notifies_group_members() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-notify-drop-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut consumer_a = Conn::connect(port);
    let mut consumer_b = Conn::connect(port);

    consumer_a.send(heartbeat("client-a"));
    assert_eq!(consumer_a.read().code, 0);
    consumer_b.send(heartbeat("client-b"));
    assert_eq!(consumer_b.read().code, 0);
    assert_eq!(
        consumer_a.read().code,
        request_code::NOTIFY_CONSUMER_IDS_CHANGED
    );

    // Close B's socket without UNREGISTER_CLIENT: the broker must clean the
    // entry up and notify the remaining member.
    drop(consumer_b);
    let notify = consumer_a.read();
    assert_eq!(
        notify.code,
        request_code::NOTIFY_CONSUMER_IDS_CHANGED,
        "disconnect must notify the group"
    );
    assert_eq!(notify.ext("consumerGroup"), Some("notify-group"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
