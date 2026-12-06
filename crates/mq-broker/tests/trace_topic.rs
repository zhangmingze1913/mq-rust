//! R676: 4.9.8 clients write TraceContext JSON to RMQ_SYS_TRACE_TOPIC.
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

fn start(dir: &std::path::Path) -> (Broker, u16, u16) {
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
            dir: dir.to_path_buf(),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok()
                && TcpStream::connect(("127.0.0.1", admin)).is_ok()
            {
                std::thread::sleep(Duration::from_millis(50));
                if broker.child.try_wait().ok().flatten().is_none() {
                    return (broker, port, admin);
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

fn http_get(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect admin");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[test]
fn trace_topic_payloads_are_indexed() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-trace-topic-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port, admin) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // 4.9.8 TraceDataEncoder output for a Pub event.
    let payload = serde_json::json!({
        "traceType": "Pub",
        "timeStamp": 1_700_000_000_000i64,
        "regionId": "DefaultRegion",
        "regionName": "DefaultRegion",
        "groupName": "trace-producer-group",
        "costTime": 0,
        "isSuccess": true,
        "requestId": "req-1",
        "contextCode": 0,
        "accessChannel": "LOCAL",
        "traceBeans": [{
            "topic": "biz-topic",
            "msgId": "trace-msg-1",
            "offsetMsgId": "offset-1",
            "tags": "tag",
            "keys": "key",
            "storeHost": "127.0.0.1:10911",
            "clientHost": "127.0.0.1",
            "storeTime": 1_700_000_000_001i64,
            "retryTimes": 0,
            "bodyLength": 10,
            "msgType": "Normal",
            "transactionState": "CommitMessage",
            "transactionId": "",
            "fromTransactionCheck": false
        }]
    });
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    send.put_ext("producerGroup", "trace-producer-group");
    send.put_ext("topic", "RMQ_SYS_TRACE_TOPIC");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from(payload.to_string());
    let response = call(&mut stream, send);
    assert_eq!(response.code, response_code::SUCCESS);

    let mut body = String::new();
    for _ in 0..50 {
        let http = http_get(admin, "/traces/4x?limit=20");
        body = http
            .split("\r\n\r\n")
            .nth(1)
            .unwrap_or_default()
            .to_string();
        if body.contains("trace-msg-1") {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        body.contains("trace-msg-1"),
        "trace payload was not indexed: {body}"
    );
    assert!(body.contains("\"traceType\":\"Pub\""), "body: {body}");
    assert!(body.contains("biz-topic"), "body: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn trace_view_lists_payloads_by_topic() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-trace-view-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port, admin) = start(&dir);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let payload = serde_json::json!({
        "traceType": "Pub",
        "timeStamp": mq_common::now_ms(),
        "groupName": "view-group",
        "requestId": "view-req",
        "traceBeans": [{
            "topic": "view-topic",
            "msgId": "view-msg-1",
            "msgType": "Normal"
        }]
    });
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    send.put_ext("producerGroup", "view-group");
    send.put_ext("topic", "RMQ_SYS_TRACE_TOPIC");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from(payload.to_string());
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    let mut body = String::new();
    for _ in 0..50 {
        let http = http_get(admin, "/traces/view?topic=view-topic&limit=10");
        body = http
            .split("\r\n\r\n")
            .nth(1)
            .unwrap_or_default()
            .to_string();
        if body.contains("view-msg-1") {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(body.contains("view-msg-1"), "trace view: {body}");
    assert!(body.contains("\"traceType\":\"Pub\""), "trace view: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
