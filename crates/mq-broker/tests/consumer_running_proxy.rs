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
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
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
            return (broker, port);
        }
        std::thread::sleep(Duration::from_millis(50));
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
