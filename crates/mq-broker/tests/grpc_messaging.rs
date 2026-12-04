//! gRPC data plane: `apache.rocketmq.v2.MessagingService.SendMessage`.
//!
//! Spawns a real broker with `--grpc-listen`, sends through the generated tonic
//! client, validates per-entry statuses, and confirms the message is readable
//! through the Remoting pull path.

use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mq_broker::grpc::messaging::messaging_service_client::MessagingServiceClient;
use mq_broker::grpc::messaging::{Code, Message, Resource, SendMessageRequest, SystemProperties};
use mq_client::Consumer;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn spawn_broker(dir: &std::path::Path, remoting: u16, grpc: u16) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{remoting}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{remoting}"))
        .arg("--grpc-listen")
        .arg(format!("127.0.0.1:{grpc}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--queues")
        .arg("4")
        .arg("--register-interval-ms")
        .arg("0")
        .arg("--trace-enabled")
        .arg("false")
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mq-broker");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", grpc)).is_ok() {
            return child;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("broker did not open the gRPC port {grpc}");
}

#[test]
fn grpc_send_message_stores_the_message() {
    let dir = temp_dir("grpc-messaging");
    std::fs::create_dir_all(&dir).unwrap();
    let remoting = free_port();
    let grpc = free_port();
    let mut child = spawn_broker(&dir, remoting, grpc);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect grpc");

    let mut user_properties = std::collections::HashMap::new();
    user_properties.insert("region".to_string(), "east".to_string());
    let request = SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-topic".into(),
            }),
            user_properties,
            system_properties: Some(SystemProperties {
                tag: Some("blue".into()),
                keys: vec!["k1".into()],
                message_id: "grpc-client-id-1".into(),
                ..Default::default()
            }),
            body: b"grpc-hello".to_vec(),
        }],
    };
    let response = runtime
        .block_on(client.send_message(request))
        .expect("send_message")
        .into_inner();
    assert_eq!(response.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(response.entries.len(), 1);
    let entry = &response.entries[0];
    assert_eq!(
        entry.status.as_ref().unwrap().code,
        Code::Ok as i32,
        "entry rejected: {}",
        entry.status.as_ref().unwrap().message
    );
    assert_eq!(entry.message_id, "grpc-client-id-1");
    assert!(entry.offset >= 0);

    // Missing topic must be rejected per entry without failing the RPC.
    let bad = SendMessageRequest {
        messages: vec![Message {
            topic: None,
            body: b"x".to_vec(),
            ..Default::default()
        }],
    };
    let bad_response = runtime
        .block_on(client.send_message(bad))
        .expect("send_message bad")
        .into_inner();
    assert_eq!(
        bad_response.entries[0].status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );

    // The message written through gRPC is visible to the Remoting pull path.
    let consumer =
        Consumer::new("grpc-consumer", vec![]).with_broker(format!("127.0.0.1:{remoting}"));
    let deadline = Instant::now() + Duration::from_secs(10);
    let messages = loop {
        let result = runtime
            .block_on(consumer.pull("grpc-topic", 0, 0, 32))
            .expect("pull");
        if !result.messages.is_empty() {
            break result.messages;
        }
        assert!(
            Instant::now() < deadline,
            "message not visible via remoting"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(messages[0].body, b"grpc-hello");
    assert!(messages[0].properties.contains("TAGS\u{1}blue"));
    assert!(messages[0].properties.contains("region\u{1}east"));

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
