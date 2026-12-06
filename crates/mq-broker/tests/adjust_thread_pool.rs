//! R796: ADJUST_CONSUMER_THREAD_POOL is proxied to the consumer client.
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
            dir: dir.to_path_buf(),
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
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    read_command(stream, &mut buf)
}

fn heartbeat(group: &str, client_id: &str, opaque: i32) -> RemotingCommand {
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, opaque);
    beat.put_ext("clientID", client_id);
    let body = serde_json::json!({
        "clientID": client_id,
        "consumerDataSet": [{
            "groupName": group,
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": [],
            "unitMode": false
        }]
    });
    beat.body = bytes::Bytes::from(body.to_string());
    beat
}

#[test]
fn adjust_thread_pool_is_proxied_to_the_consumer() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-adjust213-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    let mut consumer = TcpStream::connect(("127.0.0.1", port)).expect("consumer connect");
    consumer
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    call(&mut consumer, heartbeat("adjust-group", "cid-213", 1));

    let mut service = consumer.try_clone().expect("clone consumer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, request_code::ADJUST_CONSUMER_THREAD_POOL);
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.put_ext("threadPoolNums", "8");
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut adjust = RemotingCommand::request(213, 2);
    adjust.put_ext("consumerGroup", "adjust-group");
    adjust.put_ext("clientId", "cid-213");
    adjust.put_ext("threadPoolNums", "8");
    let response = call(&mut requester, adjust);
    responder.join().expect("consumer responder");
    assert_eq!(response.opaque, 2);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    assert_eq!(
        response
            .ext_fields
            .as_ref()
            .and_then(|fields| fields.get("threadPoolNums"))
            .map(String::as_str),
        Some("8")
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reset_offset_in_consumer_is_proxied_to_the_consumer() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reset211-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    let mut consumer = TcpStream::connect(("127.0.0.1", port)).expect("consumer connect");
    consumer
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    call(&mut consumer, heartbeat("reset211-group", "cid-211", 1));

    let mut service = consumer.try_clone().expect("clone consumer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(
            request.code,
            request_code::RESET_CONSUMER_OFFSET_IN_CONSUMER
        );
        assert_eq!(request.ext("topic"), Some("reset211-topic"));
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.put_ext("resetOk", "true");
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reset = RemotingCommand::request(211, 2);
    reset.put_ext("consumerGroup", "reset211-group");
    reset.put_ext("clientId", "cid-211");
    reset.put_ext("topic", "reset211-topic");
    reset.put_ext("timestamp", "0");
    let response = call(&mut requester, reset);
    responder.join().expect("consumer responder");
    assert_eq!(response.opaque, 2);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    assert_eq!(
        response
            .ext_fields
            .as_ref()
            .and_then(|fields| fields.get("resetOk"))
            .map(String::as_str),
        Some("true")
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
