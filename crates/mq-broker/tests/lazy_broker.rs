//! R681: broker --lazy-startup serves messages from the CQ index.
use bytes::Bytes;
use bytes::BytesMut;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn message(seq: u64) -> StoredMessage {
    StoredMessage {
        msg_id: format!("lazy-broker-{seq}"),
        topic: "lazy-broker-topic".into(),
        queue_id: 0,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: mq_common::now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 10911,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port: 10911,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from(format!("lazy-broker-body-{seq}").into_bytes()),
        properties: String::new(),
    }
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
            .arg("--lazy-startup")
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
    panic!("could not start a lazy broker");
}

#[test]
fn lazy_broker_serves_messages_and_guards_timestamp_search() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-broker-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut first_physical = 0i64;
    {
        let store = BrokerStore::open(&dir, 1).expect("seed store");
        for seq in 0..3 {
            let saved = store.append(message(seq)).expect("append");
            if seq == 0 {
                first_physical = saved.physical_offset;
            }
        }
    }

    let (broker, port) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut pull = RemotingCommand::request(request_code::PULL_MESSAGE, 1);
    pull.put_ext("consumerGroup", "lazy-broker-group");
    pull.put_ext("topic", "lazy-broker-topic");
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
    assert!(!pulled.body.is_empty(), "lazy pull must return data");

    let mut search = RemotingCommand::request(request_code::SEARCH_OFFSET_BY_TIMESTAMP, 2);
    search.put_ext("topic", "lazy-broker-topic");
    search.put_ext("queueId", "0");
    search.put_ext("timestamp", "0");
    let searched = call(&mut stream, search);
    assert_eq!(
        searched.code,
        response_code::SUCCESS,
        "search: {searched:?}"
    );
    assert_eq!(searched.ext("offset"), Some("0"), "earliest offset");

    // VIEW_MESSAGE_BY_ID is physical-offset based; lazy mode resolves it by
    // scanning the CQ entries for the matching commitlog offset.
    let mut view = RemotingCommand::request(request_code::VIEW_MESSAGE_BY_ID, 3);
    view.put_ext("offset", first_physical.to_string());
    let viewed = call(&mut stream, view);
    assert_eq!(viewed.code, response_code::SUCCESS, "view: {viewed:?}");
    assert!(!viewed.body.is_empty(), "lazy view-by-id returns the body");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
