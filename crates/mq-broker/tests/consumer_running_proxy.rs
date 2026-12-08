//! R692: GET_CONSUMER_RUNNING_INFO is proxied to a live consumer connection.
use bytes::Bytes;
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
        // Do not delete the directory here: a failed start attempt can be
        // retried with the same store, and deleting it removes test fixtures
        // such as acl files. Tests remove the directory explicitly.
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

#[test]
fn consumer_running_info_is_proxied_to_the_consumer() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-proxy307-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    // Consumer connection: heartbeat registers (group, clientId) -> sender.
    let mut consumer = TcpStream::connect(("127.0.0.1", port)).expect("consumer connect");
    consumer
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let heartbeat = serde_json::json!({
        "clientID": "cid-1",
        "consumerDataSet": [{
            "groupName": "proxy-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": [],
            "unitMode": false
        }]
    });
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    beat.put_ext("clientID", "cid-1");
    beat.body = Bytes::from(heartbeat.to_string());
    consumer.write_all(&beat.encode().unwrap()).unwrap();
    let mut consumer_buf = BytesMut::new();
    let beat_response = read_command(&mut consumer, &mut consumer_buf);
    assert_eq!(beat_response.opaque, 1);

    // Serve one proxied request on the consumer connection.
    let mut service = consumer.try_clone().expect("clone consumer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, request_code::GET_CONSUMER_RUNNING_INFO);
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.body = Bytes::from_static(b"running-info");
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut running = RemotingCommand::request(request_code::GET_CONSUMER_RUNNING_INFO, 2);
    running.put_ext("consumerGroup", "proxy-group");
    requester
        .write_all(&running.encode().unwrap())
        .expect("send 307");
    let mut requester_buf = BytesMut::new();
    let response = read_command(&mut requester, &mut requester_buf);
    assert_eq!(response.opaque, 2);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    assert_eq!(&response.body[..], b"running-info");
    responder.join().expect("consumer responder");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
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
    beat.body = Bytes::from(body.to_string());
    beat
}

#[test]
fn consumer_running_info_prefers_the_requested_client() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-proxy307-cid-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    let mut first = TcpStream::connect(("127.0.0.1", port)).expect("first connect");
    first
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut first_buf = BytesMut::new();
    first
        .write_all(&heartbeat("precise-group", "cid-1", 1).encode().unwrap())
        .unwrap();
    assert_eq!(read_command(&mut first, &mut first_buf).opaque, 1);

    let mut second = TcpStream::connect(("127.0.0.1", port)).expect("second connect");
    second
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut second_buf = BytesMut::new();
    second
        .write_all(&heartbeat("precise-group", "cid-2", 2).encode().unwrap())
        .unwrap();
    assert_eq!(read_command(&mut second, &mut second_buf).opaque, 2);

    let mut service = second.try_clone().expect("clone second");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, request_code::GET_CONSUMER_RUNNING_INFO);
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.body = Bytes::from_static(b"cid-2-info");
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut running = RemotingCommand::request(request_code::GET_CONSUMER_RUNNING_INFO, 3);
    running.put_ext("consumerGroup", "precise-group");
    running.put_ext("clientId", "cid-2");
    requester.write_all(&running.encode().unwrap()).unwrap();
    let mut requester_buf = BytesMut::new();
    let response = read_command(&mut requester, &mut requester_buf);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    assert_eq!(&response.body[..], b"cid-2-info");
    responder.join().expect("responder");

    // cid-1 may see NOTIFY_CONSUMER_IDS_CHANGED (40) when cid-2 joined, but it
    // must never receive the proxied 307 request meant for cid-2.
    first
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        match first.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                first_buf.extend_from_slice(&chunk[..n]);
                while let Some(frame) = decode_frame(&mut first_buf).expect("decode") {
                    let cmd = RemotingCommand::decode(frame).expect("command");
                    assert_ne!(
                        cmd.code,
                        request_code::GET_CONSUMER_RUNNING_INFO,
                        "cid-1 received cid-2's request: {cmd:?}"
                    );
                }
            }
            Err(_) => break,
        }
    }

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consume_message_directly_is_proxied() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-proxy309-{}-{}",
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
    let body = serde_json::json!({
        "clientID": "direct-cid",
        "consumerDataSet": [{
            "groupName": "direct-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": []
        }]
    });
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    beat.put_ext("clientID", "direct-cid");
    beat.body = Bytes::from(body.to_string());
    consumer.write_all(&beat.encode().unwrap()).unwrap();
    let mut consumer_buf = BytesMut::new();
    assert_eq!(read_command(&mut consumer, &mut consumer_buf).opaque, 1);

    let mut service = consumer.try_clone().expect("clone consumer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        assert_eq!(request.code, request_code::CONSUME_MESSAGE_DIRECTLY);
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.body = Bytes::from_static(b"direct-result");
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut direct = RemotingCommand::request(request_code::CONSUME_MESSAGE_DIRECTLY, 2);
    direct.put_ext("consumerGroup", "direct-group");
    direct.put_ext("clientId", "direct-cid");
    direct.body = Bytes::from_static(b"{}");
    requester.write_all(&direct.encode().unwrap()).unwrap();
    let mut requester_buf = BytesMut::new();
    let response = read_command(&mut requester, &mut requester_buf);
    assert_eq!(response.opaque, 2);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    assert_eq!(&response.body[..], b"direct-result");
    responder.join().expect("responder");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn invoke_broker_to_get_consumer_status_is_proxied() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-proxy223-{}-{}",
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
    let body = serde_json::json!({
        "clientID": "status-cid",
        "consumerDataSet": [{
            "groupName": "status-group",
            "consumeType": "CONSUME_PASSIVELY",
            "messageModel": "CLUSTERING",
            "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
            "subscriptionDataSet": []
        }]
    });
    let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
    beat.put_ext("clientID", "status-cid");
    beat.body = Bytes::from(body.to_string());
    consumer.write_all(&beat.encode().unwrap()).unwrap();
    let mut consumer_buf = BytesMut::new();
    assert_eq!(read_command(&mut consumer, &mut consumer_buf).opaque, 1);

    let mut service = consumer.try_clone().expect("clone consumer");
    let responder = std::thread::spawn(move || {
        let mut buf = BytesMut::new();
        let request = read_command(&mut service, &mut buf);
        // 4.9.8 broker asks the consumer with 221, not 223.
        assert_eq!(request.code, request_code::GET_CONSUMER_STATUS_FROM_CLIENT);
        let body = serde_json::json!({
            "messageQueueTable": { "status-topic@0": 7 }
        });
        let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
        response.body = Bytes::from(body.to_string());
        service.write_all(&response.encode().unwrap()).unwrap();
    });

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut status = RemotingCommand::request(223, 2);
    status.put_ext("consumerGroup", "status-group");
    status.put_ext("clientId", "status-cid");
    status.body = Bytes::from_static(b"{}");
    requester.write_all(&status.encode().unwrap()).unwrap();
    let mut requester_buf = BytesMut::new();
    let response = read_command(&mut requester, &mut requester_buf);
    assert_eq!(response.opaque, 2);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    let json: serde_json::Value = serde_json::from_slice(&response.body).expect("status body");
    assert_eq!(
        json.get("consumerTable")
            .and_then(|value| value.get("status-cid"))
            .and_then(|value| value.get("status-topic@0"))
            .and_then(|value| value.as_i64()),
        Some(7),
        "body: {json}"
    );
    responder.join().expect("responder");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consumer_status_aggregates_multiple_consumers() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-proxy223-multi-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (broker, port) = start(&dir);

    let mut services = Vec::new();
    for (index, client_id) in ["multi-cid-a", "multi-cid-b"].iter().enumerate() {
        let mut consumer = TcpStream::connect(("127.0.0.1", port)).expect("consumer connect");
        consumer
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let body = serde_json::json!({
            "clientID": client_id,
            "consumerDataSet": [{
                "groupName": "multi-status-group",
                "consumeType": "CONSUME_PASSIVELY",
                "messageModel": "CLUSTERING",
                "consumeFromWhere": "CONSUME_FROM_LAST_OFFSET",
                "subscriptionDataSet": []
            }]
        });
        let mut beat = RemotingCommand::request(request_code::HEART_BEAT, 1);
        beat.put_ext("clientID", *client_id);
        beat.body = Bytes::from(body.to_string());
        consumer.write_all(&beat.encode().unwrap()).unwrap();
        let mut consumer_buf = BytesMut::new();
        assert_eq!(read_command(&mut consumer, &mut consumer_buf).opaque, 1);
        services.push((consumer, client_id.to_string(), index));
    }

    let mut responders = Vec::new();
    for (consumer, client_id, index) in services {
        let mut service = consumer.try_clone().expect("clone consumer");
        responders.push(std::thread::spawn(move || {
            let mut buf = BytesMut::new();
            // A second HEART_BEAT makes the broker notify other consumers (code
            // 40) before we get the 221 status request; acknowledge notifications
            // and wait for the status call.
            let request = loop {
                let request = read_command(&mut service, &mut buf);
                if request.code == request_code::GET_CONSUMER_STATUS_FROM_CLIENT {
                    break request;
                }
                let mut ack = RemotingCommand::response(response_code::SUCCESS, request.opaque);
                ack.code = response_code::SUCCESS;
                service.write_all(&ack.encode().unwrap()).unwrap();
            };
            let body = serde_json::json!({
                "messageQueueTable": { format!("multi-topic@{index}"): 10 + index as i64 }
            });
            let mut response = RemotingCommand::response(response_code::SUCCESS, request.opaque);
            response.body = Bytes::from(body.to_string());
            service.write_all(&response.encode().unwrap()).unwrap();
            client_id
        }));
    }

    let mut requester = TcpStream::connect(("127.0.0.1", port)).expect("requester connect");
    requester
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut status = RemotingCommand::request(223, 2);
    status.put_ext("consumerGroup", "multi-status-group");
    status.put_ext("topic", "multi-topic");
    status.body = Bytes::from_static(b"{}");
    requester.write_all(&status.encode().unwrap()).unwrap();
    let mut requester_buf = BytesMut::new();
    let response = read_command(&mut requester, &mut requester_buf);
    assert_eq!(
        response.code,
        response_code::SUCCESS,
        "response: {response:?}"
    );
    let json: serde_json::Value = serde_json::from_slice(&response.body).expect("status body");
    let table = json.get("consumerTable").expect("consumerTable");
    for index in 0..2 {
        let key = format!("multi-cid-{}", if index == 0 { "a" } else { "b" });
        let value = table
            .get(&key)
            .and_then(|value| value.get(format!("multi-topic@{index}")))
            .and_then(|value| value.as_i64());
        assert_eq!(value, Some(10 + index), "body: {json}");
    }
    for responder in responders {
        responder.join().expect("responder");
    }

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
