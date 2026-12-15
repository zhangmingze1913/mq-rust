//! RocketMQ broker.conf DLedger keys enable the commitlog DLedger path at runtime.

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

fn free_port_pair() -> (u16, u16) {
    loop {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = first.local_addr().unwrap().port();
        if let Ok(second) = TcpListener::bind(("127.0.0.1", port + 1)) {
            drop(second);
            drop(first);
            return (port, port + 1);
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
fn rocketmq_properties_enable_dledger_commitlog_end_to_end() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dl-props-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let (listen_port, dledger_port) = free_port_pair();
    let config = dir.join("broker.properties");
    let properties = format!(
        "listenPort={listen_port}\nbrokerIP1=127.0.0.1\nbrokerName=props-broker\n\
         defaultTopicQueueNums=1\nenableDLegerCommitLog=true\ndLegerGroup=props-group\n\
         dLegerPeers=n1@127.0.0.1:{dledger_port}\ndLegerSelfId=n1\n"
    );
    std::fs::write(&config, properties).unwrap();
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
    let err = log.try_clone().unwrap();
    let _broker = Broker {
        child: Command::new(env!("CARGO_BIN_EXE_mq-broker"))
            .arg("--config-file")
            .arg(&config)
            .arg("--store-root")
            .arg(&dir)
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
    };

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut sent = false;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", listen_port)).is_ok() {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let producer = mq_client::Producer::new("dl-props", vec![])
                .with_broker(format!("127.0.0.1:{listen_port}"));
            if runtime
                .block_on(producer.send(mq_common::Message::new("dl-props-topic", "props")))
                .is_ok()
            {
                sent = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        sent,
        "send through the properties-enabled DLedger path failed"
    );

    // The configured DLedger endpoint (listenPort + 1) is serving requests.
    let mut stream = TcpStream::connect(("127.0.0.1", dledger_port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut hello = mq_protocol::RemotingCommand::request(mq_protocol::dledger_code::HEART_BEAT, 1);
    hello.body = br#"{"group":"props-group","localId":"n1","remoteId":"n1"}"#
        .to_vec()
        .into();
    stream.write_all(&hello.encode().unwrap()).unwrap();
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 4096];
    let reply = loop {
        let read = stream.read(&mut chunk).unwrap();
        assert!(read > 0);
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(frame) = mq_protocol::decode_frame(&mut buffer).unwrap() {
            break mq_protocol::RemotingCommand::decode(frame).unwrap();
        }
    };
    let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(body["code"], 200, "{body}");
    let _ = std::fs::remove_dir_all(&dir);
}
