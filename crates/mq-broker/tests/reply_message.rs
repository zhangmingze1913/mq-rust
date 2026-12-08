//! R832: SEND_REPLY_MESSAGE (324/325) pushes PUSH_REPLY_MESSAGE_TO_CLIENT (326)
//! to the producer connection identified by the REPLY_TO_CLIENT property.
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
            .arg("--store-reply-message")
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

fn read_command(stream: &mut TcpStream, buf: &mut BytesMut) -> RemotingCommand {
    let mut chunk = [0u8; 16 * 1024];
    loop {
        if let Some(frame) = decode_frame(buf).expect("decode") {
            return RemotingCommand::decode(frame).expect("command");
        }
        let n = stream.read(&mut chunk).expect("read");
        assert!(n > 0, "connection closed");
        buf.extend_from_slice(&chunk[..n]);
    }
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    let opaque = cmd.opaque;
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    loop {
        let response = read_command(stream, &mut buf);
        if response.is_response() && response.opaque == opaque {
            return response;
        }
    }
}

fn producer_heartbeat(group: &str, client_id: &str, opaque: i32) -> RemotingCommand {
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, opaque);
    beat.put_ext("clientID", client_id);
    let body = serde_json::json!({
        "clientID": client_id,
        "producerDataSet": [{ "groupName": group }]
    });
    beat.body = bytes::Bytes::from(body.to_string());
    beat
}

#[test]
fn send_reply_pushes_to_the_requesting_producer() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reply324-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    let mut producer = TcpStream::connect(("127.0.0.1", port)).expect("producer connect");
    producer
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    call(
        &mut producer,
        producer_heartbeat("reply-producer", "cid-324", 1),
    );

    let mut service = producer.try_clone().expect("clone producer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, 326);
        assert_eq!(&request.body[..], b"reply-body");
        let response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reply = RemotingCommand::request(324, 2);
    reply.put_ext("producerGroup", "reply-producer");
    reply.put_ext("topic", "reply-topic");
    reply.put_ext("queueId", "0");
    reply.put_ext("flag", "0");
    reply.put_ext("properties", "REPLY_TO_CLIENT\u{1}cid-324");
    reply.body = bytes::Bytes::from_static(b"reply-body");
    let response = call(&mut requester, reply);
    responder.join().expect("producer responder");
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");

    // storeReplyMessageEnable: the reply is appended to its topic.
    let mut stats = RemotingCommand::request(202, 20);
    stats.put_ext("topic", "reply-topic");
    let response = call(&mut requester, stats);
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    let body = String::from_utf8(response.body.to_vec()).expect("utf8 stats");
    assert!(
        body.contains("\"topic\":\"reply-topic\""),
        "reply not stored: {body}"
    );
    assert!(body.contains("\"maxOffset\":1"), "stats: {body}");

    // A failing client response surfaces as SYSTEM_ERROR.
    let mut service2 = producer.try_clone().expect("clone producer");
    let responder2 = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service2, &mut buf);
        assert_eq!(request.code, 326);
        let mut response = RemotingCommand::response(1, request.opaque);
        response.put_ext("remark", "client rejected");
        service2.write_all(&response.encode().unwrap()).unwrap();
    });
    let mut failing = RemotingCommand::request(324, 9);
    failing.put_ext("producerGroup", "reply-producer");
    failing.put_ext("topic", "reply-topic");
    failing.put_ext("properties", "REPLY_TO_CLIENT\u{1}cid-324");
    failing.body = bytes::Bytes::from_static(b"reply-body-2");
    let response = call(&mut requester, failing);
    responder2.join().expect("producer responder 2");
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");

    // Missing REPLY_TO_CLIENT is rejected.
    let mut missing = RemotingCommand::request(325, 3);
    missing.put_ext("producerGroup", "reply-producer");
    missing.put_ext("topic", "reply-topic");
    missing.put_ext("properties", "OTHER\u{1}x");
    let response = call(&mut requester, missing);
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");

    // Unknown client is rejected.
    let mut unknown = RemotingCommand::request(324, 4);
    unknown.put_ext("producerGroup", "reply-producer");
    unknown.put_ext("topic", "reply-topic");
    unknown.put_ext("properties", "REPLY_TO_CLIENT\u{1}missing-client");
    let response = call(&mut requester, unknown);
    assert_eq!(response.code, response_code::SYSTEM_ERROR, "{response:?}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reply_v2_header_is_decoded_and_pushed_as_v1() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reply-v2-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);
    let mut producer = TcpStream::connect(("127.0.0.1", port)).expect("producer connect");
    producer
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    call(
        &mut producer,
        producer_heartbeat("reply-v2-producer", "cid-325", 1),
    );

    let mut service = producer.try_clone().expect("clone producer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, 326);
        let ext = request.ext_fields.as_ref().expect("326 ext");
        assert_eq!(ext.get("topic").map(String::as_str), Some("reply-v2-topic"));
        assert!(ext
            .get("properties")
            .map(|value| value.contains("REPLY_TO_CLIENT"))
            .unwrap_or(false));
        let response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // 325 SEND_REPLY_MESSAGE_V2 with the 4.9.8 single-letter mapping:
    // a=producerGroup b=topic c=defaultTopic d=defaultTopicQueueNums e=queueId
    // f=sysFlag g=bornTimestamp h=flag i=properties j=reconsumeTimes.
    let mut reply = RemotingCommand::request(325, 2);
    reply.put_ext("a", "reply-v2-producer");
    reply.put_ext("b", "reply-v2-topic");
    reply.put_ext("c", "4");
    reply.put_ext("d", "4");
    reply.put_ext("e", "0");
    reply.put_ext("f", "0");
    reply.put_ext("g", mq_common::now_ms().to_string());
    reply.put_ext("h", "0");
    reply.put_ext(
        "i",
        "REPLY_TO_CLIENT\u{1}cid-325\u{2}CORRELATION_ID\u{1}corr-1",
    );
    reply.body = bytes::Bytes::from_static(b"reply-v2-body");
    let response = call(&mut requester, reply);
    responder.join().expect("responder");
    assert_eq!(response.code, response_code::SUCCESS, "{response:?}");
    assert!(response
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("reply message pushed"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
