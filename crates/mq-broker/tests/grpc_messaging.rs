//! gRPC data plane: `apache.rocketmq.v2.MessagingService.SendMessage`.
//!
//! Spawns a real broker with `--grpc-listen`, sends through the generated tonic
//! client, validates per-entry statuses, and confirms the message is readable
//! through the Remoting pull path.

use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mq_broker::grpc::messaging::admin_client::AdminClient;
use mq_broker::grpc::messaging::messaging_service_client::MessagingServiceClient;
use mq_broker::grpc::messaging::{
    receive_message_response::Content, AckMessageEntry, AckMessageRequest, AdminSendMessageRequest,
    ChangeInvisibleDurationRequest, ChangeLogLevelRequest, ClientType, Code,
    DeleteSubscriptionRequest, DescribeGroupAccumulationRequest, DescribeSubscriptionRequest,
    DescribeTopicStatusRequest, EndTransactionRequest, ForwardMessageToDeadLetterQueueRequest,
    FilterExpression, FilterType,
    GetConsumerRunningInfoRequest, GetOffsetRequest, GetProxyRuntimeStatsRequest,
    GetTopicRouteRequest, HeartbeatRequest, ListConsumerConnectionRequest, ListMessageRequest,
    ListSubscriptionRequest, Message, MessageQueue, MessageType, NotifyClientTerminationRequest,
    Permission, PrintThreadStackTraceRequest, PullMessageRequest, QueryAssignmentRequest,
    QueryOffsetPolicy, QueryOffsetRequest, QueryRouteRequest, QueryTimeSpanRequest,
    RecallMessageRequest, ReceiveMessageRequest, ResetGroupOffsetRequest, Resource,
    SendMessageRequest, Settings, SyncLiteSubscriptionRequest, SystemProperties, TelemetryCommand,
    TransactionResolution, TransactionSource, UpdateOffsetRequest, VerifyMessageRequest,
};
use mq_client::Consumer;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    // Nanos plus a process-local counter: two tests that share a tag and start
    // in the same millisecond must never share (and delete) one store root.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}-{seq}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn seed_remoting_subscription(remoting: u16, group: &str, topic: &str, expression: &str) {
    use std::io::{Read, Write};
    let mut stream =
        std::net::TcpStream::connect(("127.0.0.1", remoting)).expect("connect remoting");
    let body = serde_json::json!({
        "clientID": format!("raw-{group}"),
        "consumerDataSet": [{
            "groupName": group,
            "messageModel": "CLUSTERING",
            "subscriptionDataSet": [{
                "topic": topic,
                "subString": expression,
                "expressionType": "TAG",
                "classFilterMode": false,
                "tagsSet": [],
                "codeSet": [],
                "subVersion": 1
            }]
        }]
    });
    let mut command =
        mq_protocol::RemotingCommand::request(mq_protocol::request_code::HEART_BEAT, 11);
    command.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buf = [0u8; 4096];
    let read = stream.read(&mut buf).unwrap();
    assert!(read > 0, "heartbeat response expected");
}


fn create_topic_with_attributes(remoting: u16, topic: &str, attributes: &str) {
    use std::io::{Read, Write};
    let mut stream =
        std::net::TcpStream::connect(("127.0.0.1", remoting)).expect("connect remoting");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut command = mq_protocol::RemotingCommand::request(17, 77);
    command.put_ext("topic", topic);
    command.put_ext("perm", "6");
    command.put_ext("attributes", attributes);
    let payload = serde_json::json!({
        "topicName": topic,
        "readQueueNums": 4,
        "writeQueueNums": 4,
        "perm": 6,
        "attributes": attributes,
    });
    command.body = bytes::Bytes::from(serde_json::to_vec(&payload).unwrap());
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buf = bytes::BytesMut::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = mq_protocol::decode_frame(&mut buf).unwrap() {
            let response = mq_protocol::RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == 77 {
                assert_eq!(response.code, mq_protocol::response_code::SUCCESS);
                return;
            }
        }
    }
}


fn lite_subscription_ctl(
    remoting: u16,
    group: &str,
    action: &str,
    lite_topics: &[&str],
) -> i32 {
    use std::io::{Read, Write};
    let mut stream =
        std::net::TcpStream::connect(("127.0.0.1", remoting)).expect("connect remoting");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut command = mq_protocol::RemotingCommand::request(
        mq_protocol::request_code::LITE_SUBSCRIPTION_CTL,
        79,
    );
    let payload = serde_json::json!({
        "subscriptionSet": [{
            "group": group,
            "action": action,
            "topic": "bind-topic",
            "liteTopicSet": lite_topics,
            "clientId": "ctl-client",
        }],
    });
    command.body = bytes::Bytes::from(serde_json::to_vec(&payload).unwrap());
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buf = bytes::BytesMut::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = mq_protocol::decode_frame(&mut buf).unwrap() {
            let response = mq_protocol::RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == 79 {
                return response.code;
            }
        }
    }
}

fn register_settings(
    runtime: &tokio::runtime::Runtime,
    client: &mut MessagingServiceClient<tonic::transport::Channel>,
    client_id: &str,
    client_type: i32,
) {
    let pub_sub = if client_type == mq_broker::grpc::messaging::ClientType::Producer as i32 {
        mq_broker::grpc::messaging::settings::PubSub::Publishing(
            mq_broker::grpc::messaging::Publishing {
                topics: Vec::new(),
                max_body_size: 0,
                validate_message_type: false,
            },
        )
    } else {
        mq_broker::grpc::messaging::settings::PubSub::Subscription(
            mq_broker::grpc::messaging::Subscription {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "settings-group".into(),
                }),
                ..Default::default()
            },
        )
    };
    let settings = Settings {
        client_type: Some(client_type),
        pub_sub: Some(pub_sub),
        user_agent: Some(mq_broker::grpc::messaging::Ua {
            language: mq_broker::grpc::messaging::Language::Rust as i32,
            version: "5.0.0".into(),
        }),
        ..Default::default()
    };
    let command = TelemetryCommand {
        status: None,
        command: Some(mq_broker::grpc::messaging::telemetry_command::Command::Settings(settings)),
    };
    let mut request = tonic::Request::new(tokio_stream::iter(vec![command]));
    request
        .metadata_mut()
        .insert("x-mq-client-id", client_id.parse().expect("metadata value"));
    let response = runtime
        .block_on(client.telemetry(request))
        .expect("telemetry");
    let mut stream = response.into_inner();
    let reply = runtime
        .block_on(stream.message())
        .expect("telemetry stream")
        .expect("telemetry reply");
    assert_eq!(reply.status.as_ref().unwrap().code, Code::Ok as i32);
}

fn update_group_attributes(remoting: u16, group: &str, attributes: serde_json::Value) {
    use std::io::{Read, Write};
    let mut stream =
        std::net::TcpStream::connect(("127.0.0.1", remoting)).expect("connect remoting");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut command = mq_protocol::RemotingCommand::request(225, 78);
    let payload = serde_json::json!({
        "groupConfigList": [{
            "groupName": group,
            "attributes": attributes,
        }],
    });
    command.body = bytes::Bytes::from(serde_json::to_vec(&payload).unwrap());
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buf = bytes::BytesMut::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = mq_protocol::decode_frame(&mut buf).unwrap() {
            let response = mq_protocol::RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == 78 {
                assert_eq!(response.code, mq_protocol::response_code::SUCCESS);
                return;
            }
        }
    }
}

fn spawn_broker_retry(dir: &std::path::Path, extra_env: &[(&str, &str)]) -> (Child, u16, u16) {
    for _ in 0..5 {
        let remoting = free_port();
        let grpc = free_port();
        if let Some(child) = spawn_broker_with_env(dir, remoting, grpc, extra_env) {
            return (child, remoting, grpc);
        }
    }
    panic!("could not start a broker on ephemeral ports");
}

/// Spawn one attempt; returns None when the broker never opened its gRPC port
/// (typically because a parallel test grabbed the ephemeral port first).
fn spawn_broker_with_env(
    dir: &std::path::Path,
    remoting: u16,
    grpc: u16,
    extra_env: &[(&str, &str)],
) -> Option<Child> {
    std::fs::create_dir_all(dir).expect("recreate store dir");
    let log = std::fs::File::create(dir.join(format!("broker-{grpc}.log"))).ok()?;
    let err = log.try_clone().ok()?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_mq-broker"));
    command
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
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    // Keep empty-queue receives fast in tests; individual tests override it.
    command.env("MQ_GRPC_LONG_POLL_MS", "200");
    // Legacy mixed-type behavior for most gRPC tests; the topic-type test
    // overrides this to NORMAL to verify the 5.5.1 auto-create default.
    command.env("MQ_DEFAULT_TOPIC_MESSAGE_TYPE", "MIXED");
    // Most legacy fixtures omit x-mq-client-id; strict coverage is exercised by
    // grpc_send_message_requires_client_id_metadata which overrides this to 0.
    command.env("MQ_GRPC_LEGACY_ALLOW_MISSING_CLIENT_ID", "1");
    for (key, value) in extra_env {
        command.env(key, value);
    }
    let mut child = command.spawn().expect("spawn mq-broker");
    let log_path = dir.join(format!("broker-{grpc}.log"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        // If the child already exited (usually AddrInUse after a concurrent
        // test grabbed the same ephemeral port) retry with fresh ports.
        if child.try_wait().ok().flatten().is_some() {
            break;
        }
        // Only connect once our broker logged that the gRPC listener is up;
        // otherwise the connection may land on another test's broker.
        let started = std::fs::read_to_string(&log_path)
            .map(|log| log.contains("grpc messaging server listening"))
            .unwrap_or(false);
        if started
            && TcpStream::connect(("127.0.0.1", grpc)).is_ok()
            && TcpStream::connect(("127.0.0.1", remoting)).is_ok()
        {
            return Some(child);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    None
}

#[test]
fn grpc_send_message_stores_the_message() {
    let dir = temp_dir("grpc-messaging");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[]);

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
        bad_response.status.as_ref().unwrap().code,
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

#[test]
fn grpc_receive_and_ack_advance_the_consumer_offset() {
    let dir = temp_dir("grpc-receive");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);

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

    for seq in 0..2 {
        let request = SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-recv-topic".into(),
                }),
                body: format!("recv-{seq}").into_bytes(),
                system_properties: Some(SystemProperties {
                    message_id: format!("recv-id-{seq}"),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        };
        let response = runtime
            .block_on(client.send_message(request))
            .expect("send")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-recv-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 2,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive))
        .expect("receive")
        .into_inner();
    let mut delivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        match frame.content {
            Some(Content::Message(message)) => delivered.push(message),
            Some(Content::Status(status)) => {
                assert_eq!(status.code, Code::Ok as i32, "status: {}", status.message)
            }
            Some(Content::DeliveryTimestamp(_)) | None => {}
        }
    }
    assert_eq!(delivered.len(), 2, "batch_size messages delivered");
    let bodies: Vec<Vec<u8>> = delivered.iter().map(|m| m.body.clone()).collect();
    assert_eq!(bodies, vec![b"recv-0".to_vec(), b"recv-1".to_vec()]);

    let entries: Vec<AckMessageEntry> = delivered
        .iter()
        .map(|message| {
            let system = message.system_properties.as_ref().unwrap();
            AckMessageEntry {
                message_id: system.message_id.clone(),
                receipt_handle: system.receipt_handle.clone().unwrap_or_default(),
                lite_topic: None,
            }
        })
        .collect();
    let ack = AckMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-recv-topic".into(),
        }),
        entries,
    };
    let ack_response = runtime
        .block_on(client.ack_message(ack))
        .expect("ack")
        .into_inner();
    assert_eq!(ack_response.entries.len(), 2);
    for entry in &ack_response.entries {
        assert_eq!(entry.status.as_ref().unwrap().code, Code::Ok as i32);
    }

    // Ack advanced the offset to 2: the next receive has nothing to deliver.
    let again = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-recv-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(again))
        .expect("receive again")
        .into_inner();
    let mut extra = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            extra += 1;
        }
    }
    assert_eq!(extra, 0, "acked messages must not be redelivered");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_route_assignment_and_heartbeat() {
    let dir = temp_dir("grpc-route");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_FIFO_GROUPS", "grpc-fifo-assign-group")]);
    update_group_attributes(
        remoting,
        "grpc-disabled-group",
        serde_json::json!({"consume.enable": "false"}),
    );
    update_group_attributes(
        remoting,
        "grpc-fifo-attr-group",
        serde_json::json!({"consume.message.orderly": "true"}),
    );
    assert_eq!(
        lite_subscription_ctl(remoting, "grpc-disabled-group", "PARTIAL_ADD", &["lite-a"]),
        mq_protocol::response_code::ILLEGAL_OPERATION
    );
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

    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-route-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("query_route")
        .into_inner();
    assert_eq!(route.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(
        route.message_queues.len(),
        4,
        "one queue per --queues entry"
    );
    for (index, queue) in route.message_queues.iter().enumerate() {
        assert_eq!(queue.id, index as i32);
        assert_eq!(queue.permission, Permission::ReadWrite as i32);
        let broker = queue.broker.as_ref().expect("broker");
        let endpoints = broker.endpoints.as_ref().expect("endpoints");
        let address = endpoints.addresses.first().expect("address");
        assert_eq!(address.host, "127.0.0.1");
        assert_eq!(address.port, i32::from(grpc));
    }

    let assignment = runtime
        .block_on(client.query_assignment(QueryAssignmentRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-route-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-assign-group".into(),
            }),
            endpoints: None,
        }))
        .expect("query_assignment")
        .into_inner();
    assert_eq!(assignment.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(assignment.assignments.len(), 1);
    let ids: Vec<i32> = assignment
        .assignments
        .iter()
        .filter_map(|assignment| assignment.message_queue.as_ref().map(|queue| queue.id))
        .collect();
    assert_eq!(ids, vec![-1], "non-FIFO assignment is POP mode (queue -1)");

    let fifo_assignment = runtime
        .block_on(client.query_assignment(QueryAssignmentRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-route-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-fifo-assign-group".into(),
            }),
            endpoints: None,
        }))
        .expect("query FIFO assignment")
        .into_inner();
    assert_eq!(fifo_assignment.status.as_ref().unwrap().code, Code::Ok as i32);
    let fifo_ids: Vec<i32> = fifo_assignment
        .assignments
        .iter()
        .filter_map(|assignment| assignment.message_queue.as_ref().map(|queue| queue.id))
        .collect();
    assert_eq!(fifo_ids, vec![0, 1, 2, 3], "FIFO returns every queue");

    let attr_fifo = runtime
        .block_on(client.query_assignment(QueryAssignmentRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-route-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-fifo-attr-group".into(),
            }),
            endpoints: None,
        }))
        .expect("query attribute FIFO assignment")
        .into_inner();
    let attr_ids: Vec<i32> = attr_fifo
        .assignments
        .iter()
        .filter_map(|assignment| assignment.message_queue.as_ref().map(|queue| queue.id))
        .collect();
    assert_eq!(
        attr_ids,
        vec![0, 1, 2, 3],
        "admin consume.message.orderly marks the group FIFO"
    );

    register_settings(
        &runtime,
        &mut client,
        "assign-client",
        ClientType::PushConsumer as i32,
    );
    let mut heartbeat = tonic::Request::new(HeartbeatRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-assign-group".into(),
        }),
        client_type: ClientType::PushConsumer as i32,
    });
    heartbeat
        .metadata_mut()
        .insert("x-mq-client-id", "assign-client".parse().unwrap());
    let heartbeat = runtime
        .block_on(client.heartbeat(heartbeat))
        .expect("heartbeat")
        .into_inner();
    assert_eq!(heartbeat.status.as_ref().unwrap().code, Code::Ok as i32);

    // 5.5.1 requires Telemetry Settings before Heartbeat.
    let missing_settings = runtime
        .block_on(client.heartbeat(HeartbeatRequest {
            group: None,
            client_type: ClientType::Unspecified as i32,
        }))
        .expect("heartbeat without settings")
        .into_inner();
    assert_eq!(
        missing_settings.status.as_ref().unwrap().code,
        Code::UnrecognizedClientType as i32
    );

    let mut stream = runtime
        .block_on(client.receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-disabled-group".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-route-topic".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 1,
            invisible_duration: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            auto_renew: false,
            long_polling_timeout: None,
            attempt_id: String::new(),
        }))
        .expect("receive with consume disabled")
        .into_inner();
    let frame = runtime
        .block_on(stream.message())
        .expect("receive status")
        .expect("status frame");
    match frame.content {
        Some(Content::Status(status)) => {
            assert_eq!(status.code, Code::InternalServerError as i32);
            assert!(status.message.contains("no permission"), "{status:?}");
        }
        other => panic!("expected status frame, got {other:?}"),
    }

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_invisible_duration_controls_redelivery() {
    let dir = temp_dir("grpc-invisible");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let topic = "grpc-invisible-topic";
    for seq in 0..2 {
        let request = SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                body: format!("inv-{seq}").into_bytes(),
                system_properties: Some(SystemProperties {
                    message_id: format!("inv-id-{seq}"),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        };
        runtime
            .block_on(client.send_message(request))
            .expect("send");
    }

    let receive = |batch: i32| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "inv-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: batch,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive")
        .into_inner();
    let mut first = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            first.push(message);
        }
    }
    assert_eq!(first.len(), 2);

    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive again")
        .into_inner();
    let mut repeated = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            repeated += 1;
        }
    }
    assert_eq!(repeated, 0, "invisible messages must not be redelivered");

    // Make the second message visible again and expect only that one back.
    let second = first[1].system_properties.as_ref().unwrap();
    let handle = second.receipt_handle.clone().unwrap_or_default();
    let change = ChangeInvisibleDurationRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "inv-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: topic.into(),
        }),
        receipt_handle: handle.clone(),
        lite_topic: None,
        invisible_duration: Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }),
        message_id: second.message_id.clone(),
    };
    let changed = runtime
        .block_on(client.change_invisible_duration(change))
        .expect("change invisible duration")
        .into_inner();
    assert_eq!(changed.status.as_ref().unwrap().code, Code::Ok as i32);
    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive after change")
        .into_inner();
    let mut redelivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            redelivered.push(message);
        }
    }
    assert_eq!(redelivered.len(), 1, "only the re-visible message returns");
    assert_eq!(redelivered[0].body, b"inv-1");

    // Ack it: the committed offset jumps past both messages.
    let ack = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "inv-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            entries: vec![AckMessageEntry {
                message_id: second.message_id.clone(),
                receipt_handle: handle,
                lite_topic: None,
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(
        ack.entries[0].status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive after ack")
        .into_inner();
    let mut after_ack = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            after_ack += 1;
        }
    }
    assert_eq!(
        after_ack, 0,
        "acked offset 1 must not be redelivered while offset 0 is invisible"
    );

    // Make the unacked head visible, prove it is still there, then ack it.
    let first_system = first[0].system_properties.as_ref().unwrap();
    let change_first = ChangeInvisibleDurationRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "inv-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: topic.into(),
        }),
        receipt_handle: first_system.receipt_handle.clone().unwrap_or_default(),
        invisible_duration: Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }),
        message_id: first_system.message_id.clone(),
        lite_topic: None,
    };
    let changed = runtime
        .block_on(client.change_invisible_duration(change_first))
        .expect("make head visible")
        .into_inner();
    assert_eq!(changed.status.as_ref().unwrap().code, Code::Ok as i32);
    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive head")
        .into_inner();
    let mut head = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            head.push(message.body);
        }
    }
    assert_eq!(head, vec![b"inv-0".to_vec()], "unacked offset 0 must survive");
    runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "inv-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            entries: vec![AckMessageEntry {
                message_id: first_system.message_id.clone(),
                receipt_handle: first_system.receipt_handle.clone().unwrap_or_default(),
                lite_topic: None,
            }],
        }))
        .expect("ack head")
        .into_inner();
    let mut stream = runtime
        .block_on(client.receive_message(receive(2)))
        .expect("receive after ack both")
        .into_inner();
    let mut drained = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            drained += 1;
        }
    }
    assert_eq!(drained, 0, "all acked offsets must be committed");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_telemetry_and_client_termination() {
    let dir = temp_dir("grpc-telemetry");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_FIFO_GROUPS", "telemetry-consumer-group")]);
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
    let telemetry_request = |commands: Vec<TelemetryCommand>| {
        let mut request = tonic::Request::new(tokio_stream::iter(commands));
        request
            .metadata_mut()
            .insert("x-mq-client-id", "telemetry-client".parse().unwrap());
        request
    };

    let settings = |client_type: i32| TelemetryCommand {
        status: None,
        command: Some(
            mq_broker::grpc::messaging::telemetry_command::Command::Settings(Settings {
                client_type: Some(client_type),
                pub_sub: Some(mq_broker::grpc::messaging::settings::PubSub::Publishing(
                    mq_broker::grpc::messaging::Publishing {
                        topics: vec![Resource {
                            resource_namespace: String::new(),
                            name: "telemetry-topic".into(),
                        }],
                        max_body_size: 4 * 1024 * 1024,
                        validate_message_type: true,
                    },
                )),
                ..Default::default()
            }),
        ),
    };
    let mut stream = runtime
        .block_on(client.telemetry(telemetry_request(vec![settings(
            ClientType::Producer as i32,
        )])))
        .expect("telemetry")
        .into_inner();
    let frame = runtime
        .block_on(stream.message())
        .expect("telemetry stream")
        .expect("frame");
    assert_eq!(frame.status.as_ref().unwrap().code, Code::Ok as i32);
    match frame.command {
        Some(mq_broker::grpc::messaging::telemetry_command::Command::Settings(echoed)) => {
            // The 5.x client only resolves its settings future when the broker
            // sends a Settings command back, so the settings must round-trip.
            assert_eq!(echoed.client_type, Some(ClientType::Producer as i32));
            let Some(mq_broker::grpc::messaging::settings::PubSub::Publishing(publishing)) =
                echoed.pub_sub
            else {
                panic!("expected echoed publishing settings");
            };
            assert_eq!(publishing.max_body_size, 4 * 1024 * 1024);
            assert!(publishing.validate_message_type);
            assert_eq!(publishing.topics.len(), 1);
            assert_eq!(publishing.topics[0].name, "telemetry-topic");
            assert_eq!(
                echoed.backoff_policy.as_ref().map(|policy| policy.max_attempts),
                Some(3)
            );
        }
        other => panic!("expected echoed settings, got {other:?}"),
    }

    let consumer_settings = TelemetryCommand {
        status: None,
        command: Some(
            mq_broker::grpc::messaging::telemetry_command::Command::Settings(
                mq_broker::grpc::messaging::Settings {
                    client_type: Some(ClientType::SimpleConsumer as i32),
                    pub_sub: Some(mq_broker::grpc::messaging::settings::PubSub::Subscription(
                        mq_broker::grpc::messaging::Subscription {
                            group: Some(Resource {
                                resource_namespace: String::new(),
                                name: "telemetry-consumer-group".into(),
                            }),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
            ),
        ),
    };
    let mut consumer_stream = runtime
        .block_on(client.telemetry(telemetry_request(vec![consumer_settings])))
        .expect("consumer telemetry")
        .into_inner();
    let frame = runtime
        .block_on(consumer_stream.message())
        .expect("consumer telemetry stream")
        .expect("frame");
    assert_eq!(frame.status.as_ref().unwrap().code, Code::Ok as i32);
    let Some(mq_broker::grpc::messaging::telemetry_command::Command::Settings(echoed)) =
        frame.command
    else {
        panic!("expected subscription settings for a consumer");
    };
    assert_eq!(
        echoed.backoff_policy.as_ref().map(|policy| policy.max_attempts),
        Some(17)
    );
    let Some(mq_broker::grpc::messaging::settings::PubSub::Subscription(subscription)) =
        echoed.pub_sub
    else {
        panic!("expected subscription settings for a consumer");
    };
    assert_eq!(
        subscription.receive_batch_size,
        Some(32),
        "5.5.1 advertises batch 32 even for FIFO consumer groups"
    );
    assert_eq!(subscription.fifo, Some(true));
    assert_eq!(
        subscription
            .long_polling_timeout
            .as_ref()
            .map(|duration| duration.seconds),
        Some(20),
        "5.5.1 advertises the 20s max long-polling window"
    );

    let non_fifo = TelemetryCommand {
        status: None,
        command: Some(
            mq_broker::grpc::messaging::telemetry_command::Command::Settings(
                mq_broker::grpc::messaging::Settings {
                    client_type: Some(ClientType::SimpleConsumer as i32),
                    pub_sub: Some(mq_broker::grpc::messaging::settings::PubSub::Subscription(
                        mq_broker::grpc::messaging::Subscription {
                            group: Some(Resource {
                                resource_namespace: String::new(),
                                name: "plain-consumer-group".into(),
                            }),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
            ),
        ),
    };
    let mut plain_stream = runtime
        .block_on(client.telemetry(telemetry_request(vec![non_fifo])))
        .expect("plain telemetry")
        .into_inner();
    let frame = runtime
        .block_on(plain_stream.message())
        .expect("plain telemetry stream")
        .expect("frame");
    let Some(mq_broker::grpc::messaging::settings::PubSub::Subscription(plain)) =
        frame.command.and_then(|command| match command {
            mq_broker::grpc::messaging::telemetry_command::Command::Settings(settings) => {
                settings.pub_sub
            }
        })
    else {
        panic!("expected subscription settings for a plain consumer");
    };
    assert_eq!(plain.fifo, Some(false));
    assert_eq!(plain.receive_batch_size, Some(32));

    // 5.5.1 ClientActivity.buildSubscriptionData wraps FilterAPI.build errors
    // with ILLEGAL_FILTER_EXPRESSION and the telemetry stream reports
    // INVALID_ARGUMENT with the "expression format is not correct" message.
    let invalid_filter = TelemetryCommand {
        status: None,
        command: Some(
            mq_broker::grpc::messaging::telemetry_command::Command::Settings(Settings {
                client_type: Some(ClientType::SimpleConsumer as i32),
                pub_sub: Some(mq_broker::grpc::messaging::settings::PubSub::Subscription(
                    mq_broker::grpc::messaging::Subscription {
                        group: Some(Resource {
                            resource_namespace: String::new(),
                            name: "invalid-filter-group".into(),
                        }),
                        subscriptions: vec![mq_broker::grpc::messaging::SubscriptionEntry {
                            topic: Some(Resource {
                                resource_namespace: String::new(),
                                name: "telemetry-topic".into(),
                            }),
                            expression: Some(FilterExpression {
                                r#type: FilterType::Sql as i32,
                                expression: String::new(),
                            }),
                        }],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
        ),
    };
    let mut invalid_stream = runtime
        .block_on(client.telemetry(telemetry_request(vec![invalid_filter])))
        .expect("invalid filter telemetry")
        .into_inner();
    let invalid_error = runtime
        .block_on(invalid_stream.message())
        .expect_err("invalid subscription filter must end the telemetry stream");
    assert_eq!(invalid_error.code(), tonic::Code::InvalidArgument);
    assert!(invalid_error
        .message()
        .contains("expression format is not correct"));

    let mut stream = runtime
        .block_on(client.telemetry(telemetry_request(vec![settings(
            ClientType::Unspecified as i32,
        )])))
        .expect("telemetry without client type")
        .into_inner();
    let frame = runtime
        .block_on(stream.message())
        .expect("stream")
        .expect("frame");
    assert_eq!(frame.status.as_ref().unwrap().code, Code::BadRequest as i32);

    let mut termination = tonic::Request::new(NotifyClientTerminationRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "telemetry-group".into(),
        }),
    });
    termination
        .metadata_mut()
        .insert("x-mq-client-id", "telemetry-client".parse().unwrap());
    let terminated = runtime
        .block_on(client.notify_client_termination(termination))
        .expect("notify termination")
        .into_inner();
    assert_eq!(terminated.status.unwrap().code, Code::Ok as i32);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_end_transaction_commits_and_rolls_back() {
    let dir = temp_dir("grpc-txn");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let send = |msg_id: &str, body: &str| SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "tx-grpc-topic".into(),
            }),
            body: body.as_bytes().to_vec(),
            system_properties: Some(SystemProperties {
                message_id: msg_id.into(),
                message_type: MessageType::Transaction as i32,
                ..Default::default()
            }),
            ..Default::default()
        }],
    };

    let committed = runtime
        .block_on(client.send_message(send("tx-msg-1", "tx-commit")))
        .expect("send transactional")
        .into_inner();
    let entry = &committed.entries[0];
    assert_eq!(entry.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(entry.transaction_id, "tx-msg-1");

    let consumer =
        Consumer::new("tx-grpc-consumer", vec![]).with_broker(format!("127.0.0.1:{remoting}"));
    let before = runtime
        .block_on(consumer.pull("tx-grpc-topic", 0, 0, 32))
        .expect("pull before commit");
    assert!(
        before.messages.is_empty(),
        "half messages must stay invisible"
    );

    let end = |msg_id: &str, resolution: TransactionResolution| EndTransactionRequest {
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "tx-grpc-topic".into(),
        }),
        message_id: msg_id.into(),
        transaction_id: msg_id.into(),
        resolution: resolution as i32,
        source: TransactionSource::SourceClient as i32,
        trace_context: String::new(),
    };
    let commit_request = end("tx-msg-1", TransactionResolution::Commit);
    let commit = runtime
        .block_on(client.end_transaction(commit_request))
        .expect("commit")
        .into_inner();
    assert_eq!(commit.status.as_ref().unwrap().code, Code::Ok as i32);

    let deadline = Instant::now() + Duration::from_secs(10);
    let delivered = loop {
        let result = runtime
            .block_on(consumer.pull("tx-grpc-topic", 0, 0, 32))
            .expect("pull after commit");
        if !result.messages.is_empty() {
            break result.messages;
        }
        assert!(Instant::now() < deadline, "committed message not visible");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(delivered[0].body, b"tx-commit");

    runtime
        .block_on(client.send_message(send("tx-msg-2", "tx-rollback")))
        .expect("send rolled back");
    let rollback_request = end("tx-msg-2", TransactionResolution::Rollback);
    let rollback = runtime
        .block_on(client.end_transaction(rollback_request))
        .expect("rollback")
        .into_inner();
    assert_eq!(rollback.status.as_ref().unwrap().code, Code::Ok as i32);
    let after = runtime
        .block_on(consumer.pull("tx-grpc-topic", 0, 1, 32))
        .expect("pull after rollback");
    assert!(
        after.messages.is_empty(),
        "rolled back message must not be visible"
    );

    // 5.5.1 treats UNKNOWN as one-way NOT_TYPE: return OK and leave the half
    // message pending (it can still be committed afterwards).
    runtime
        .block_on(client.send_message(send("tx-msg-3", "tx-unknown")))
        .expect("send unknown-resolution");
    let unknown_resolution = end("tx-msg-3", TransactionResolution::Unspecified);
    let pending = runtime
        .block_on(client.end_transaction(unknown_resolution))
        .expect("unknown resolution")
        .into_inner();
    assert_eq!(pending.status.as_ref().unwrap().code, Code::Ok as i32);
    let commit_pending = end("tx-msg-3", TransactionResolution::Commit);
    let committed_pending = runtime
        .block_on(client.end_transaction(commit_pending))
        .expect("commit pending after unknown")
        .into_inner();
    assert_eq!(
        committed_pending.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let unknown_request = end("tx-missing", TransactionResolution::Commit);
    let unknown = runtime
        .block_on(client.end_transaction(unknown_request))
        .expect("commit unknown")
        .into_inner();
    assert_eq!(unknown.status.as_ref().unwrap().code, Code::NotFound as i32);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_service_queries_and_sends() {
    let dir = temp_dir("grpc-admin");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut admin = runtime
        .block_on(AdminClient::connect(address.clone()))
        .expect("connect admin");

    let stats = runtime
        .block_on(admin.get_proxy_runtime_stats(GetProxyRuntimeStatsRequest {}))
        .expect("runtime stats")
        .into_inner();
    assert_eq!(stats.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!stats.version.is_empty());
    assert_eq!(stats.proxy_name, format!("127.0.0.1:{grpc}"));

    let sent = runtime
        .block_on(admin.admin_send_message(AdminSendMessageRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "admin-grpc-topic".into(),
            }),
            tag: Some("console".into()),
            key: Some("k-admin".into()),
            body: b"admin-hello".to_vec(),
            user_properties: std::collections::HashMap::new(),
            system_properties: None,
            ext_info: std::collections::HashMap::new(),
        }))
        .expect("admin send")
        .into_inner();
    assert_eq!(sent.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!sent.message_id.is_empty());

    let consumer =
        Consumer::new("admin-grpc-consumer", vec![]).with_broker(format!("127.0.0.1:{remoting}"));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let result = runtime
            .block_on(consumer.pull("admin-grpc-topic", 0, 0, 32))
            .expect("pull admin message");
        if !result.messages.is_empty() {
            assert_eq!(result.messages[0].body, b"admin-hello");
            assert!(result.messages[0].properties.contains("TAGS\u{1}console"));
            break;
        }
        assert!(Instant::now() < deadline, "admin message not visible");
        std::thread::sleep(Duration::from_millis(50));
    }

    let described = runtime
        .block_on(admin.describe_topic_status(DescribeTopicStatusRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "admin-grpc-topic".into(),
            }),
        }))
        .expect("describe topic")
        .into_inner();
    assert_eq!(described.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(described.topic_message_type, MessageType::Normal as i32);

    let missing = runtime
        .block_on(admin.describe_topic_status(DescribeTopicStatusRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: String::new(),
            }),
        }))
        .expect("describe empty topic")
        .into_inner();
    assert_eq!(
        missing.status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );

    let route = runtime
        .block_on(admin.get_topic_route(GetTopicRouteRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "admin-grpc-topic".into(),
            }),
            network_type: 0,
            protocol_type: "grpc".into(),
            stream_request_type: false,
            client_address: "127.0.0.1:0".into(),
        }))
        .expect("topic route")
        .into_inner();
    assert_eq!(route.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(route.topic_route_data.contains("\"brokerDatas\""));
    assert!(route
        .topic_route_data
        .contains(&format!("127.0.0.1:{grpc}")));

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_accumulation_and_subscriptions() {
    let dir = temp_dir("grpc-admin-acc");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut admin = runtime
        .block_on(AdminClient::connect(format!("http://127.0.0.1:{grpc}")))
        .expect("connect admin");

    for seq in 0..2 {
        let sent = runtime
            .block_on(admin.admin_send_message(AdminSendMessageRequest {
                deployment_name: None,
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "acc-topic".into(),
                }),
                tag: None,
                key: None,
                body: format!("acc-{seq}").into_bytes(),
                user_properties: std::collections::HashMap::new(),
                system_properties: None,
                ext_info: std::collections::HashMap::new(),
            }))
            .expect("admin send")
            .into_inner();
        assert_eq!(sent.status.as_ref().unwrap().code, Code::Ok as i32);
    }

    let request = || DescribeGroupAccumulationRequest {
        deployment_name: None,
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "acc-group".into(),
        }),
        topics: vec![Resource {
            resource_namespace: String::new(),
            name: "acc-topic".into(),
        }],
        lite_topic: None,
    };
    let accumulated = runtime
        .block_on(admin.describe_group_accumulation(request()))
        .expect("accumulation")
        .into_inner();
    assert_eq!(accumulated.status.as_ref().unwrap().code, Code::Ok as i32);
    let total = accumulated.accumulation.as_ref().expect("total");
    assert_eq!(total.ready_messages, 2);
    assert_eq!(total.accumulation, 2);
    let per_topic = accumulated
        .topic_accumulation
        .get("acc-topic")
        .expect("topic");
    assert_eq!(per_topic.accumulation, 2);

    // Consume and ack the first message: the committed offset moves to 1.
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");
    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "acc-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "acc-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive))
        .expect("receive")
        .into_inner();
    let mut delivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered.push(message);
        }
    }
    assert_eq!(delivered.len(), 1);
    let system = delivered[0].system_properties.as_ref().unwrap();
    let ack = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "acc-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "acc-topic".into(),
            }),
            entries: vec![AckMessageEntry {
                message_id: system.message_id.clone(),
                receipt_handle: system.receipt_handle.clone().unwrap_or_default(),
                lite_topic: None,
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(
        ack.entries[0].status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let after = runtime
        .block_on(admin.describe_group_accumulation(request()))
        .expect("accumulation after ack")
        .into_inner();
    assert_eq!(after.accumulation.as_ref().unwrap().accumulation, 1);

    let empty_group = runtime
        .block_on(
            admin.describe_group_accumulation(DescribeGroupAccumulationRequest {
                deployment_name: None,
                group: None,
                topics: Vec::new(),
                lite_topic: None,
            }),
        )
        .expect("empty group")
        .into_inner();
    assert_eq!(
        empty_group.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    // No Remoting heartbeats were sent, so the subscription table is empty but
    // the RPC still succeeds.
    let subscriptions = runtime
        .block_on(admin.list_subscription(ListSubscriptionRequest {
            deployment_name: None,
            topic: None,
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "acc-group".into(),
            }),
        }))
        .expect("list subscription")
        .into_inner();
    assert_eq!(subscriptions.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(subscriptions.subscription_info.is_empty());

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_query_message_and_reset_offset() {
    let dir = temp_dir("grpc-admin-query");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut admin = runtime
        .block_on(AdminClient::connect(format!("http://127.0.0.1:{grpc}")))
        .expect("connect admin");

    let mut message_ids = Vec::new();
    for (seq, key) in ["k0", "k1"].iter().enumerate() {
        let sent = runtime
            .block_on(admin.admin_send_message(AdminSendMessageRequest {
                deployment_name: None,
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "query-topic".into(),
                }),
                tag: None,
                key: Some((*key).to_string()),
                body: format!("query-{seq}").into_bytes(),
                user_properties: std::collections::HashMap::new(),
                system_properties: None,
                ext_info: std::collections::HashMap::new(),
            }))
            .expect("admin send")
            .into_inner();
        message_ids.push(sent.message_id);
    }

    let request = |search_key| ListMessageRequest {
        deployment_name: None,
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "query-topic".into(),
        }),
        max_message_nums: 10,
        begin_timestamp: None,
        end_timestamp: None,
        search_key,
        scroll_id: None,
        page_num: None,
        page_size: None,
        broker_name: None,
        queue_id: None,
    };

    let by_id = runtime
        .block_on(admin.query_message(request(Some(
            mq_broker::grpc::messaging::list_message_request::SearchKey::MessageId(
                message_ids[0].clone(),
            ),
        ))))
        .expect("query by id")
        .into_inner();
    assert_eq!(by_id.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(by_id.messages.len(), 1);
    assert_eq!(by_id.messages[0].body, b"query-0");

    let by_key = runtime
        .block_on(admin.query_message(request(Some(
            mq_broker::grpc::messaging::list_message_request::SearchKey::MessageKey("k1".into()),
        ))))
        .expect("query by key")
        .into_inner();
    assert_eq!(by_key.messages.len(), 1);
    assert_eq!(by_key.messages[0].body, b"query-1");

    let by_time = runtime
        .block_on(admin.query_message(request(None)))
        .expect("query by time")
        .into_inner();
    assert!(by_time.messages.len() >= 2);
    let bodies: Vec<Vec<u8>> = by_time.messages.iter().map(|m| m.body.clone()).collect();
    assert!(bodies.contains(&b"query-0".to_vec()));
    assert!(bodies.contains(&b"query-1".to_vec()));

    let reset = runtime
        .block_on(admin.reset_group_offset(ResetGroupOffsetRequest {
            deployment_name: None,
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "reset-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "query-topic".into(),
            }),
            reset_timestamp: Some(prost_types::Timestamp {
                seconds: mq_common::now_ms() / 1_000 + 1,
                nanos: 0,
            }),
        }))
        .expect("reset offset")
        .into_inner();
    assert_eq!(reset.status.as_ref().unwrap().code, Code::Ok as i32);

    let accumulated = runtime
        .block_on(
            admin.describe_group_accumulation(DescribeGroupAccumulationRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "reset-group".into(),
                }),
                topics: vec![Resource {
                    resource_namespace: String::new(),
                    name: "query-topic".into(),
                }],
                lite_topic: None,
            }),
        )
        .expect("accumulation after reset")
        .into_inner();
    assert_eq!(accumulated.accumulation.as_ref().unwrap().accumulation, 0);

    let missing = runtime
        .block_on(admin.reset_group_offset(ResetGroupOffsetRequest {
            deployment_name: None,
            group: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "query-topic".into(),
            }),
            reset_timestamp: None,
        }))
        .expect("reset without group")
        .into_inner();
    assert_eq!(
        missing.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_change_log_level() {
    let dir = temp_dir("grpc-log-level");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut admin = runtime
        .block_on(AdminClient::connect(format!("http://127.0.0.1:{grpc}")))
        .expect("connect admin");

    let level = |level: i32| ChangeLogLevelRequest { level };
    for (value, expected) in [
        (
            mq_broker::grpc::messaging::change_log_level_request::Level::Debug as i32,
            "debug",
        ),
        (
            mq_broker::grpc::messaging::change_log_level_request::Level::Error as i32,
            "error",
        ),
        (
            mq_broker::grpc::messaging::change_log_level_request::Level::Trace as i32,
            "trace",
        ),
    ] {
        let response = runtime
            .block_on(admin.change_log_level(level(value)))
            .expect("change log level")
            .into_inner();
        assert!(
            response.remark.contains(expected),
            "expected `{expected}` in remark: {}",
            response.remark
        );
    }

    // The broker keeps serving after the filter reloads.
    let sent = runtime
        .block_on(admin.admin_send_message(AdminSendMessageRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "log-level-topic".into(),
            }),
            tag: None,
            key: None,
            body: b"still-alive".to_vec(),
            user_properties: std::collections::HashMap::new(),
            system_properties: None,
            ext_info: std::collections::HashMap::new(),
        }))
        .expect("send after reload")
        .into_inner();
    assert_eq!(sent.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!sent.message_id.is_empty());

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_client_connection_tracking() {
    let dir = temp_dir("grpc-clients");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(address.clone()))
        .expect("connect messaging");
    let mut admin = runtime
        .block_on(AdminClient::connect(address))
        .expect("connect admin");

    register_settings(
        &runtime,
        &mut client,
        "client-track-1",
        ClientType::PushConsumer as i32,
    );
    let mut heartbeat = tonic::Request::new(HeartbeatRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "track-group".into(),
        }),
        client_type: ClientType::PushConsumer as i32,
    });
    heartbeat.metadata_mut().insert(
        "x-mq-client-id",
        "client-track-1".parse().expect("metadata value"),
    );
    let response = runtime
        .block_on(client.heartbeat(heartbeat))
        .expect("heartbeat")
        .into_inner();
    assert_eq!(response.status.as_ref().unwrap().code, Code::Ok as i32);

    let connections = runtime
        .block_on(
            admin.list_consumer_connection(ListConsumerConnectionRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "track-group".into(),
                }),
                topic: None,
                lite_topic: None,
            }),
        )
        .expect("list connections")
        .into_inner();
    assert_eq!(connections.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(connections.client_info.len(), 1);
    assert_eq!(connections.client_info[0].client_id, "client-track-1");
    assert_eq!(connections.client_info[0].language, "RUST");
    assert_eq!(connections.client_info[0].version, "5.0.0");

    let running = runtime
        .block_on(
            admin.get_consumer_running_info(GetConsumerRunningInfoRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "track-group".into(),
                }),
                client_id: "client-track-1".into(),
            }),
        )
        .expect("running info")
        .into_inner();
    assert_eq!(running.status.as_ref().unwrap().code, Code::Ok as i32);
    let info = running.consumer_running_info.expect("running info");
    assert_eq!(info.properties.get("clientId").unwrap(), "client-track-1");
    assert_eq!(info.properties.get("group").unwrap(), "track-group");

    let missing = runtime
        .block_on(
            admin.get_consumer_running_info(GetConsumerRunningInfoRequest {
                deployment_name: None,
                group: None,
                client_id: "missing-client".into(),
            }),
        )
        .expect("missing client")
        .into_inner();
    assert_eq!(missing.status.as_ref().unwrap().code, Code::NotFound as i32);

    let stats = runtime
        .block_on(admin.get_proxy_runtime_stats(GetProxyRuntimeStatsRequest {}))
        .expect("stats")
        .into_inner();
    assert!(stats.connections >= 1);
    assert!(stats.consumers >= 1);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_client_ttl_and_running_tables() {
    let dir = temp_dir("grpc-clients-ttl");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[("MQ_GRPC_CLIENT_TTL_MS", "400")]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(address.clone()))
        .expect("connect messaging");
    let mut admin = runtime
        .block_on(AdminClient::connect(address))
        .expect("connect admin");

    let heartbeat = |client_id: &'static str, group: &'static str| {
        let mut request = tonic::Request::new(HeartbeatRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: group.into(),
            }),
            client_type: ClientType::PushConsumer as i32,
        });
        request
            .metadata_mut()
            .insert("x-mq-client-id", client_id.parse().expect("metadata value"));
        request
    };

    register_settings(
        &runtime,
        &mut client,
        "ttl-client",
        ClientType::PushConsumer as i32,
    );
    runtime
        .block_on(client.heartbeat(heartbeat("ttl-client", "ttl-group")))
        .expect("heartbeat");
    let listed = runtime
        .block_on(
            admin.list_consumer_connection(ListConsumerConnectionRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "ttl-group".into(),
                }),
                topic: None,
                lite_topic: None,
            }),
        )
        .expect("list")
        .into_inner();
    assert_eq!(listed.client_info.len(), 1);

    std::thread::sleep(Duration::from_millis(700));
    let pruned = runtime
        .block_on(
            admin.list_consumer_connection(ListConsumerConnectionRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "ttl-group".into(),
                }),
                topic: None,
                lite_topic: None,
            }),
        )
        .expect("list after ttl")
        .into_inner();
    assert!(
        pruned.client_info.is_empty(),
        "clients must expire after the TTL"
    );

    // Seed a subscription through a real Remoting HEART_BEAT, then ask for the
    // running info of a tracked gRPC client of the same group.
    let mut stream =
        std::net::TcpStream::connect(("127.0.0.1", remoting)).expect("connect remoting");
    let body = serde_json::json!({
        "clientID": "raw-consumer-1",
        "consumerDataSet": [{
            "groupName": "tbl-group",
            "messageModel": "CLUSTERING",
            "subscriptionDataSet": [{
                "topic": "tbl-topic",
                "subString": "*",
                "expressionType": "TAG",
                "classFilterMode": false,
                "tagsSet": [],
                "codeSet": [],
                "subVersion": 1
            }]
        }]
    });
    let mut command =
        mq_protocol::RemotingCommand::request(mq_protocol::request_code::HEART_BEAT, 11);
    command.body = bytes::Bytes::from(serde_json::to_vec(&body).unwrap());
    use std::io::{Read, Write};
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buf = [0u8; 4096];
    let read = stream.read(&mut buf).unwrap();
    assert!(read > 0, "heartbeat response expected");

    let connections = runtime
        .block_on(
            admin.list_consumer_connection(ListConsumerConnectionRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "tbl-group".into(),
                }),
                topic: None,
                lite_topic: None,
            }),
        )
        .expect("list remoting connection")
        .into_inner();
    assert_eq!(connections.status.as_ref().unwrap().code, Code::Ok as i32);
    let remoting_client = connections
        .client_info
        .iter()
        .find(|client| client.client_id == "raw-consumer-1")
        .expect("remoting consumer connection");
    assert_eq!(remoting_client.language, "RUST");
    assert_eq!(remoting_client.version, "0");

    register_settings(
        &runtime,
        &mut client,
        "tbl-client",
        ClientType::PushConsumer as i32,
    );
    runtime
        .block_on(client.heartbeat(heartbeat("tbl-client", "tbl-group")))
        .expect("heartbeat tbl");
    let running = runtime
        .block_on(
            admin.get_consumer_running_info(GetConsumerRunningInfoRequest {
                deployment_name: None,
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "tbl-group".into(),
                }),
                client_id: "tbl-client".into(),
            }),
        )
        .expect("running info")
        .into_inner();
    assert_eq!(running.status.as_ref().unwrap().code, Code::Ok as i32);
    let info = running.consumer_running_info.expect("running info");
    assert!(
        info.subscriptions.contains_key("tbl-topic"),
        "subscription from Remoting heartbeat missing: {:?}",
        info.subscriptions
    );
    assert!(
        info.consume_status_table.contains_key("tbl-topic"),
        "consume status table missing the topic"
    );
    assert!(
        !info.message_queue_table.is_empty(),
        "process queue table must list the queues"
    );
    let item = &info.message_queue_table[0];
    assert!(item.process_queue_info.as_ref().unwrap().locked);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_forward_to_dead_letter_queue() {
    let dir = temp_dir("grpc-dlq");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(address.clone()))
        .expect("connect messaging");

    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "dlq-topic".into(),
                }),
                body: b"dlq-hello".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "dlq-msg-1".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = |batch: i32| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "dlq-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "dlq-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: batch,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive(1)))
        .expect("receive")
        .into_inner();
    let mut delivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered.push(message);
        }
    }
    assert_eq!(delivered.len(), 1);
    let system = delivered[0].system_properties.as_ref().unwrap();
    let receipt = system.receipt_handle.clone().expect("receipt handle");

    let bad = runtime
        .block_on(client.forward_message_to_dead_letter_queue(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "dlq-group".into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "dlq-topic".into(),
                }),
                receipt_handle: "invalid-receipt".into(),
                message_id: "dlq-msg-1".into(),
                delivery_attempt: 3,
                max_delivery_attempts: 2,
                lite_topic: None,
            },
        ))
        .expect("forward invalid")
        .into_inner();
    assert_eq!(bad.status.as_ref().unwrap().code, Code::BadRequest as i32);

    let forwarded = runtime
        .block_on(client.forward_message_to_dead_letter_queue(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "dlq-group".into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "dlq-topic".into(),
                }),
                receipt_handle: receipt,
                message_id: "dlq-msg-1".into(),
                delivery_attempt: 3,
                max_delivery_attempts: 2,
                lite_topic: None,
            },
        ))
        .expect("forward")
        .into_inner();
    assert_eq!(forwarded.status.as_ref().unwrap().code, Code::Ok as i32);

    let consumer =
        Consumer::new("dlq-consumer", vec![]).with_broker(format!("127.0.0.1:{remoting}"));
    let deadline = Instant::now() + Duration::from_secs(10);
    let dlq_messages = loop {
        let result = runtime
            .block_on(consumer.pull("%DLQ%dlq-group", 0, 0, 32))
            .expect("pull dlq");
        if !result.messages.is_empty() {
            break result.messages;
        }
        assert!(
            Instant::now() < deadline,
            "message not found in the dead letter queue"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(dlq_messages[0].body, b"dlq-hello");
    assert!(dlq_messages[0]
        .properties
        .contains("REAL_TOPIC\u{1}dlq-topic"));
    assert!(dlq_messages[0].properties.contains("REAL_QUEUE_ID\u{1}0"));

    let mut stream = runtime
        .block_on(client.receive_message(receive(8)))
        .expect("receive after forward")
        .into_inner();
    let mut remaining = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            remaining += 1;
        }
    }
    assert_eq!(remaining, 0, "forwarded message must not be redelivered");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_offsets_query_and_update() {
    let dir = temp_dir("grpc-offsets");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    for seq in 0..3 {
        let sent = runtime
            .block_on(client.send_message(SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "offset-topic".into(),
                    }),
                    body: format!("offset-{seq}").into_bytes(),
                    system_properties: Some(SystemProperties {
                        message_id: format!("offset-id-{seq}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            }))
            .expect("send")
            .into_inner();
        assert_eq!(
            sent.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let queue = || MessageQueue {
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "offset-topic".into(),
        }),
        id: 0,
        ..Default::default()
    };
    let query = |policy: QueryOffsetPolicy| QueryOffsetRequest {
        message_queue: Some(queue()),
        query_offset_policy: policy as i32,
        timestamp: None,
    };

    let beginning = runtime
        .block_on(client.query_offset(query(QueryOffsetPolicy::Beginning)))
        .expect("query beginning")
        .into_inner();
    assert_eq!(beginning.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(beginning.offset, 0);

    let end = runtime
        .block_on(client.query_offset(query(QueryOffsetPolicy::End)))
        .expect("query end")
        .into_inner();
    assert_eq!(end.offset, 3);

    let timestamp = runtime
        .block_on(client.query_offset(QueryOffsetRequest {
            message_queue: Some(queue()),
            query_offset_policy: QueryOffsetPolicy::Timestamp as i32,
            timestamp: Some(prost_types::Timestamp {
                seconds: mq_common::now_ms() / 1_000 + 1,
                nanos: 0,
            }),
        }))
        .expect("query timestamp")
        .into_inner();
    assert_eq!(timestamp.offset, 3);

    let group = || Resource {
        resource_namespace: String::new(),
        name: "offset-group".into(),
    };
    let initial = runtime
        .block_on(client.get_offset(GetOffsetRequest {
            group: Some(group()),
            message_queue: Some(queue()),
        }))
        .expect("get offset")
        .into_inner();
    assert_eq!(initial.offset, 0);

    let updated = runtime
        .block_on(client.update_offset(UpdateOffsetRequest {
            group: Some(group()),
            message_queue: Some(queue()),
            offset: 2,
        }))
        .expect("update offset")
        .into_inner();
    assert_eq!(updated.status.as_ref().unwrap().code, Code::Ok as i32);

    let after = runtime
        .block_on(client.get_offset(GetOffsetRequest {
            group: Some(group()),
            message_queue: Some(queue()),
        }))
        .expect("get offset after update")
        .into_inner();
    assert_eq!(after.offset, 2);

    let mut stream = runtime
        .block_on(client.receive_message(ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
            group: Some(group()),
            message_queue: Some(queue()),
            filter_expression: None,
            batch_size: 8,
            invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
            auto_renew: false,
        }))
        .expect("receive from updated offset")
        .into_inner();
    let mut delivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered.push(message);
        }
    }
    assert_eq!(delivered.len(), 1, "only the third message is left");
    assert_eq!(delivered[0].body, b"offset-2");

    let invalid = runtime
        .block_on(client.update_offset(UpdateOffsetRequest {
            group: Some(group()),
            message_queue: Some(queue()),
            offset: -1,
        }))
        .expect("invalid update")
        .into_inner();
    assert_eq!(
        invalid.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_pull_message_by_offset() {
    let dir = temp_dir("grpc-pull");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    for seq in 0..3 {
        let sent = runtime
            .block_on(client.send_message(SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: "pull-topic".into(),
                    }),
                    body: format!("pull-{seq}").into_bytes(),
                    system_properties: Some(SystemProperties {
                        message_id: format!("pull-id-{seq}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            }))
            .expect("send")
            .into_inner();
        assert_eq!(
            sent.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let request = |offset: i64| PullMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "pull-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "pull-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        offset,
        batch_size: 8,
        filter_expression: None,
        long_polling_timeout: None,
    };

    let mut stream = runtime
        .block_on(client.pull_message(request(1)))
        .expect("pull")
        .into_inner();
    let mut bodies = Vec::new();
    let mut next_offset = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        match frame.content {
            Some(mq_broker::grpc::messaging::pull_message_response::Content::Message(message)) => {
                bodies.push(message.body)
            }
            Some(mq_broker::grpc::messaging::pull_message_response::Content::NextOffset(
                offset,
            )) => next_offset = Some(offset),
            Some(mq_broker::grpc::messaging::pull_message_response::Content::Status(status)) => {
                panic!("unexpected status: {status:?}")
            }
            None => {}
        }
    }
    assert_eq!(bodies, vec![b"pull-1".to_vec(), b"pull-2".to_vec()]);
    assert_eq!(next_offset, Some(3));

    let mut stream = runtime
        .block_on(client.pull_message(request(3)))
        .expect("pull at end")
        .into_inner();
    let mut at_end = 0;
    let mut end_next = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        match frame.content {
            Some(mq_broker::grpc::messaging::pull_message_response::Content::Message(_)) => {
                at_end += 1
            }
            Some(mq_broker::grpc::messaging::pull_message_response::Content::NextOffset(
                offset,
            )) => end_next = Some(offset),
            _ => {}
        }
    }
    assert_eq!(at_end, 0);
    assert_eq!(end_next, Some(3));

    let mut stream = runtime
        .block_on(client.pull_message(PullMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "pull-group".into(),
            }),
            message_queue: None,
            offset: 0,
            batch_size: 8,
            filter_expression: None,
            long_polling_timeout: None,
        }))
        .expect("pull without queue")
        .into_inner();
    let frame = runtime
        .block_on(stream.message())
        .expect("stream")
        .expect("frame");
    match frame.content {
        Some(mq_broker::grpc::messaging::pull_message_response::Content::Status(status)) => {
            assert_eq!(status.code, Code::BadRequest as i32)
        }
        _ => panic!("expected a status frame"),
    }

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_subscription_and_time_span() {
    let dir = temp_dir("grpc-admin-sub");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(&dir, &[]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(address.clone()))
        .expect("connect messaging");
    let mut admin = runtime
        .block_on(AdminClient::connect(address))
        .expect("connect admin");

    let first_id = runtime
        .block_on(admin.admin_send_message(AdminSendMessageRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "span-topic".into(),
            }),
            tag: Some("tagA".into()),
            key: None,
            body: b"span-body".to_vec(),
            user_properties: std::collections::HashMap::new(),
            system_properties: None,
            ext_info: std::collections::HashMap::new(),
        }))
        .expect("send one")
        .into_inner()
        .message_id;
    runtime
        .block_on(admin.admin_send_message(AdminSendMessageRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "span-topic".into(),
            }),
            tag: Some("tagB".into()),
            key: None,
            body: b"span-body-2".to_vec(),
            user_properties: std::collections::HashMap::new(),
            system_properties: None,
            ext_info: std::collections::HashMap::new(),
        }))
        .expect("send two");

    seed_remoting_subscription(remoting, "span-group", "span-topic", "tagA");
    register_settings(
        &runtime,
        &mut client,
        "span-client",
        ClientType::PushConsumer as i32,
    );
    let mut heartbeat = tonic::Request::new(HeartbeatRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "span-group".into(),
        }),
        client_type: ClientType::PushConsumer as i32,
    });
    heartbeat
        .metadata_mut()
        .insert("x-mq-client-id", "span-client".parse().unwrap());
    runtime
        .block_on(client.heartbeat(heartbeat))
        .expect("heartbeat");

    let described = runtime
        .block_on(admin.describe_subscription(DescribeSubscriptionRequest {
            deployment_name: None,
            topic: None,
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "span-group".into(),
            }),
        }))
        .expect("describe subscription")
        .into_inner();
    assert_eq!(described.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(described.client_subscription_info.len(), 1);
    let info = &described.client_subscription_info[0];
    assert_eq!(info.client_info.as_ref().unwrap().client_id, "span-client");
    let subscription = info.subscription_info.as_ref().unwrap();
    assert!(subscription.online);
    assert_eq!(subscription.expression.as_ref().unwrap().expression, "tagA");

    let span = runtime
        .block_on(admin.query_time_span(QueryTimeSpanRequest {
            deployment_name: None,
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "span-group".into(),
            }),
            topics: vec![Resource {
                resource_namespace: String::new(),
                name: "span-topic".into(),
            }],
        }))
        .expect("time span")
        .into_inner();
    assert_eq!(span.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(!span.queue_time_span_list.is_empty());
    let queue_span = &span.queue_time_span_list[0];
    assert!(queue_span.max_timestamp > 0);
    assert!(queue_span.delay_time_ms >= 0);

    let trace = runtime
        .block_on(
            admin.print_thread_stack_trace(PrintThreadStackTraceRequest {
                deployment_name: None,
                client_id: "span-client".into(),
                group: None,
            }),
        )
        .expect("trace")
        .into_inner();
    assert_eq!(trace.status.as_ref().unwrap().code, Code::Ok as i32);
    assert!(trace.thread_stack_trace.unwrap().contains("span-client"));

    let missing_trace = runtime
        .block_on(
            admin.print_thread_stack_trace(PrintThreadStackTraceRequest {
                deployment_name: None,
                client_id: "missing-client".into(),
                group: None,
            }),
        )
        .expect("trace missing")
        .into_inner();
    assert_eq!(
        missing_trace.status.as_ref().unwrap().code,
        Code::NotFound as i32
    );

    let verified = runtime
        .block_on(admin.verify_message(VerifyMessageRequest {
            deployment_name: None,
            client_id: "span-client".into(),
            group: None,
            topic: None,
            message_id: first_id.clone(),
        }))
        .expect("verify")
        .into_inner();
    assert_eq!(verified.status.as_ref().unwrap().code, Code::Ok as i32);

    let missing_message = runtime
        .block_on(admin.verify_message(VerifyMessageRequest {
            deployment_name: None,
            client_id: "span-client".into(),
            group: None,
            topic: None,
            message_id: "no-such-message".into(),
        }))
        .expect("verify missing")
        .into_inner();
    assert_eq!(
        missing_message.status.as_ref().unwrap().code,
        Code::NotFound as i32
    );

    let deleted = runtime
        .block_on(admin.delete_subscription(DeleteSubscriptionRequest {
            deployment_name: None,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "span-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "span-group".into(),
            }),
            expression: None,
        }))
        .expect("delete")
        .into_inner();
    assert_eq!(deleted.status.as_ref().unwrap().code, Code::Ok as i32);

    let after = runtime
        .block_on(admin.describe_subscription(DescribeSubscriptionRequest {
            deployment_name: None,
            topic: None,
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "span-group".into(),
            }),
        }))
        .expect("describe after delete")
        .into_inner();
    assert!(after.client_subscription_info.is_empty());

    let invalid = runtime
        .block_on(admin.delete_subscription(DeleteSubscriptionRequest {
            deployment_name: None,
            topic: None,
            group: None,
            expression: None,
        }))
        .expect("delete invalid")
        .into_inner();
    assert_eq!(
        invalid.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_recall_delay_message_and_sync_lite_subscription() {
    let dir = temp_dir("grpc-recall-lite");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(
        &dir,
        &[
            ("MQ_LITE_CLIENT_QUOTA", "2"),
            ("MQ_LITE_MAX_SUBSCRIPTIONS", "2"),
        ],
    );
    update_group_attributes(remoting, "lite-group", serde_json::json!({"lite.bind.topic": "bind-topic"}));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    let due = mq_common::now_ms() + 60_000;
    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "recall-topic".into(),
                }),
                body: b"delayed-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "recall-msg-1".into(),
                    delivery_timestamp: Some(prost_types::Timestamp {
                        seconds: due / 1_000,
                        nanos: 0,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send delayed")
        .into_inner();
    let entry = &sent.entries[0];
    assert_eq!(entry.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(entry.message_id, "recall-msg-1");
    assert_eq!(entry.recall_handle, "recall-msg-1");

    // The delayed message must not be visible to consumers before its due time.
    let mut stream = runtime
        .block_on(client.pull_message(PullMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "recall-group".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "recall-topic".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            offset: 0,
            batch_size: 8,
            filter_expression: None,
            long_polling_timeout: None,
        }))
        .expect("pull delayed")
        .into_inner();
    let mut delivered = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(mq_broker::grpc::messaging::pull_message_response::Content::Message(_)) =
            frame.content
        {
            delivered += 1;
        }
    }
    assert_eq!(delivered, 0, "delayed message must stay invisible");

    let invalid = runtime
        .block_on(client.recall_message(RecallMessageRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "recall-topic".into(),
            }),
            recall_handle: String::new(),
        }))
        .expect("recall empty")
        .into_inner();
    assert_eq!(
        invalid.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    let recalled = runtime
        .block_on(client.recall_message(RecallMessageRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "recall-topic".into(),
            }),
            recall_handle: "recall-msg-1".into(),
        }))
        .expect("recall")
        .into_inner();
    assert_eq!(recalled.status.as_ref().unwrap().code, Code::Ok as i32);
    assert_eq!(recalled.message_id, "recall-msg-1");

    let again = runtime
        .block_on(client.recall_message(RecallMessageRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "recall-topic".into(),
            }),
            recall_handle: "recall-msg-1".into(),
        }))
        .expect("recall again")
        .into_inner();
    assert_eq!(again.status.as_ref().unwrap().code, Code::NotFound as i32);

    let normal = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "recall-topic".into(),
                }),
                body: b"normal-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "normal-msg-1".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send normal")
        .into_inner();
    assert!(normal.entries[0].recall_handle.is_empty());

    let synced = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: vec!["lite-a".into(), "lite-b".into()],
            version: Some(1),
            offset_option: None,
        }))
        .expect("sync lite")
        .into_inner();
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);

    let cleared = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::CompleteRemove as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: Vec::new(),
            version: Some(2),
            offset_option: None,
        }))
        .expect("clear lite")
        .into_inner();
    assert_eq!(cleared.status.as_ref().unwrap().code, Code::Ok as i32);

    let bad_sync = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: None,
            group: None,
            lite_topic_set: vec!["lite-a".into()],
            version: None,
            offset_option: None,
        }))
        .expect("sync without group")
        .into_inner();
    assert_eq!(
        bad_sync.status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );

    let bad_lite = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: vec!["bad topic!".into()],
            version: None,
            offset_option: None,
        }))
        .expect("sync with invalid lite topic")
        .into_inner();
    assert_eq!(
        bad_lite.status.as_ref().unwrap().code,
        Code::IllegalLiteTopic as i32
    );

    let wrong_bind = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "other-bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: vec!["lite-a".into()],
            version: None,
            offset_option: None,
        }))
        .expect("sync wrong bind topic")
        .into_inner();
    assert_eq!(
        wrong_bind.status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );

    let many_lite: Vec<String> = (0..303).map(|index| format!("lite-{index}")).collect();
    let over_quota = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: many_lite,
            version: None,
            offset_option: None,
        }))
        .expect("sync over quota")
        .into_inner();
    assert_eq!(
        over_quota.status.as_ref().unwrap().code,
        Code::LiteSubscriptionQuotaExceeded as i32
    );

    let filled = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-group".into(),
            }),
            lite_topic_set: vec!["lite-a".into(), "lite-b".into()],
            version: None,
            offset_option: None,
        }))
        .expect("fill global quota")
        .into_inner();
    assert_eq!(filled.status.as_ref().unwrap().code, Code::Ok as i32);

    let global_over = runtime
        .block_on(client.sync_lite_subscription(SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "bind-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "lite-global-group".into(),
            }),
            lite_topic_set: vec!["lite-c".into()],
            version: None,
            offset_option: None,
        }))
        .expect("global override quota")
        .into_inner();
    assert_eq!(
        global_over.status.as_ref().unwrap().code,
        Code::LiteSubscriptionQuotaExceeded as i32
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

fn auth_header(access_key: &str, secret: &str, content: &str) -> String {
    let signature = mq_broker::hmac::base64(&mq_broker::hmac::hmac_sha1(
        secret.as_bytes(),
        content.as_bytes(),
    ));
    format!(
        "MQv2-HMAC-SHA1 Credential={access_key}, SignedContent={}, Signature={signature}",
        mq_broker::hmac::base64(content.as_bytes())
    )
}

#[test]
fn grpc_authentication_required() {
    let dir = temp_dir("grpc-auth");
    std::fs::create_dir_all(&dir).unwrap();
    let acl_path = dir.join("acl.json");
    std::fs::write(
        &acl_path,
        r#"{"accounts":[{"accessKey":"ak","secretKey":"secret","permissions":[{"topic":"*","perm":"ANY"}]}]}"#,
    )
    .unwrap();
    let acl = acl_path.to_str().unwrap().to_string();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_ACL_FILE", acl.as_str())]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    let message = || SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "auth-topic".into(),
            }),
            body: b"auth-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: "auth-msg".into(),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };

    let missing = runtime
        .block_on(client.send_message(message()))
        .expect_err("request without authorization must fail");
    assert_eq!(missing.code(), tonic::Code::Unauthenticated);

    let mut request = tonic::Request::new(message());
    request.metadata_mut().insert(
        "x-mq-authorization",
        auth_header("ak", "secret", "signed-content")
            .parse()
            .unwrap(),
    );
    let sent = runtime
        .block_on(client.send_message(request))
        .expect("signed request")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let mut wrong = tonic::Request::new(message());
    wrong.metadata_mut().insert(
        "x-mq-authorization",
        auth_header("ak", "wrong-secret", "signed-content")
            .parse()
            .unwrap(),
    );
    let rejected = runtime
        .block_on(client.send_message(wrong))
        .expect_err("bad signature must fail");
    assert_eq!(rejected.code(), tonic::Code::Unauthenticated);

    let mut unknown = tonic::Request::new(message());
    unknown.metadata_mut().insert(
        "x-mq-authorization",
        auth_header("nobody", "secret", "signed-content")
            .parse()
            .unwrap(),
    );
    let rejected = runtime
        .block_on(client.send_message(unknown))
        .expect_err("unknown access key must fail");
    assert_eq!(rejected.code(), tonic::Code::Unauthenticated);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_topic_authorization() {
    let dir = temp_dir("grpc-authz");
    std::fs::create_dir_all(&dir).unwrap();
    let acl_path = dir.join("acl.json");
    std::fs::write(
        &acl_path,
        r#"{"accounts":[
            {"accessKey":"writer","secretKey":"writer-secret","permissions":[{"topic":"write-topic","perm":"WRITE"}]},
            {"accessKey":"reader","secretKey":"reader-secret","permissions":[{"topic":"write-topic","perm":"READ"}]}
        ]}"#,
    )
    .unwrap();
    let acl = acl_path.to_str().unwrap().to_string();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_ACL_FILE", acl.as_str())]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    let message = || SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "write-topic".into(),
            }),
            body: b"authz-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: "authz-msg".into(),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let pull = || PullMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "authz-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "write-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        offset: 0,
        batch_size: 8,
        filter_expression: None,
        long_polling_timeout: None,
    };
    fn signed<T>(header: String, request: &mut tonic::Request<T>) {
        request.metadata_mut().insert(
            "x-mq-authorization",
            header.parse().expect("metadata value"),
        );
    }

    let mut writer_send = tonic::Request::new(message());
    signed(
        auth_header("writer", "writer-secret", "c1"),
        &mut writer_send,
    );
    let sent = runtime
        .block_on(client.send_message(writer_send))
        .expect("writer can send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let mut reader_send = tonic::Request::new(message());
    signed(
        auth_header("reader", "reader-secret", "c2"),
        &mut reader_send,
    );
    let denied = runtime
        .block_on(client.send_message(reader_send))
        .expect_err("reader must not send");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let mut reader_pull = tonic::Request::new(pull());
    signed(
        auth_header("reader", "reader-secret", "c3"),
        &mut reader_pull,
    );
    let mut stream = runtime
        .block_on(client.pull_message(reader_pull))
        .expect("reader can pull")
        .into_inner();
    let mut delivered = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(mq_broker::grpc::messaging::pull_message_response::Content::Message(_)) =
            frame.content
        {
            delivered += 1;
        }
    }
    assert_eq!(delivered, 1);

    let mut writer_pull = tonic::Request::new(pull());
    signed(
        auth_header("writer", "writer-secret", "c4"),
        &mut writer_pull,
    );
    let denied = runtime
        .block_on(client.pull_message(writer_pull))
        .expect_err("writer must not pull");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_admin_and_group_authorization() {
    let dir = temp_dir("grpc-admin-authz");
    std::fs::create_dir_all(&dir).unwrap();
    let acl_path = dir.join("acl.json");
    std::fs::write(
        &acl_path,
        r#"{"accounts":[
            {"accessKey":"admin","secretKey":"admin-secret","permissions":[{"topic":"*","perm":"ANY"}]},
            {"accessKey":"writer","secretKey":"writer-secret","permissions":[{"topic":"write-topic","perm":"WRITE"}]},
            {"accessKey":"grouped","secretKey":"grouped-secret","permissions":[{"topic":"write-topic","group":"allowed-group","perm":"READ"}]}
        ]}"#,
    )
    .unwrap();
    let acl = acl_path.to_str().unwrap().to_string();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_ACL_FILE", acl.as_str())]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let address = format!("http://127.0.0.1:{grpc}");
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(address.clone()))
        .expect("connect messaging");
    let mut admin = runtime
        .block_on(AdminClient::connect(address))
        .expect("connect admin");

    fn signed<T>(header: String, request: &mut tonic::Request<T>) {
        request.metadata_mut().insert(
            "x-mq-authorization",
            header.parse().expect("metadata value"),
        );
    }

    let mut send = tonic::Request::new(SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "write-topic".into(),
            }),
            body: b"admin-authz".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: "admin-authz-msg".into(),
                ..Default::default()
            }),
            ..Default::default()
        }],
    });
    signed(auth_header("writer", "writer-secret", "a1"), &mut send);
    runtime
        .block_on(client.send_message(send))
        .expect("writer send");

    let level = || ChangeLogLevelRequest {
        level: mq_broker::grpc::messaging::change_log_level_request::Level::Debug as i32,
    };
    let mut denied_log = tonic::Request::new(level());
    signed(
        auth_header("writer", "writer-secret", "a2"),
        &mut denied_log,
    );
    let denied = runtime
        .block_on(admin.change_log_level(denied_log))
        .expect_err("writer must not change log level");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let mut allowed_log = tonic::Request::new(level());
    signed(auth_header("admin", "admin-secret", "a3"), &mut allowed_log);
    let changed = runtime
        .block_on(admin.change_log_level(allowed_log))
        .expect("admin can change log level")
        .into_inner();
    assert!(changed.remark.contains("debug"));

    let delete = || DeleteSubscriptionRequest {
        deployment_name: None,
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "write-topic".into(),
        }),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "write-group".into(),
        }),
        expression: None,
    };
    let mut denied_delete = tonic::Request::new(delete());
    signed(
        auth_header("writer", "writer-secret", "a4"),
        &mut denied_delete,
    );
    let denied = runtime
        .block_on(admin.delete_subscription(denied_delete))
        .expect_err("writer must not delete subscriptions");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let mut allowed_delete = tonic::Request::new(delete());
    signed(
        auth_header("admin", "admin-secret", "a5"),
        &mut allowed_delete,
    );
    let deleted = runtime
        .block_on(admin.delete_subscription(allowed_delete))
        .expect("admin can delete subscriptions")
        .into_inner();
    assert_eq!(deleted.status.as_ref().unwrap().code, Code::Ok as i32);

    let receive = |group: &str| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "write-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let mut denied_receive = tonic::Request::new(receive("denied-group"));
    signed(
        auth_header("grouped", "grouped-secret", "a6"),
        &mut denied_receive,
    );
    let denied = runtime
        .block_on(client.receive_message(denied_receive))
        .expect_err("group without permission must be rejected");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let mut allowed_receive = tonic::Request::new(receive("allowed-group"));
    signed(
        auth_header("grouped", "grouped-secret", "a7"),
        &mut allowed_receive,
    );
    let mut stream = runtime
        .block_on(client.receive_message(allowed_receive))
        .expect("group can consume")
        .into_inner();
    let mut delivered = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            delivered += 1;
        }
    }
    assert_eq!(delivered, 1);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_acl_hot_reload_and_ack_group_authz() {
    let dir = temp_dir("grpc-acl-reload");
    std::fs::create_dir_all(&dir).unwrap();
    let acl_path = dir.join("acl.json");
    let write_acl = |perm: &str| {
        std::fs::write(
            &acl_path,
            format!(
                r#"{{"accounts":[
                    {{"accessKey":"hot","secretKey":"hot-secret","permissions":[{{"topic":"hot-topic","perm":"{perm}"}}]}},
                    {{"accessKey":"grouped","secretKey":"grouped-secret","permissions":[{{"topic":"hot-topic","group":"allowed-group","perm":"READ"}}]}},
                    {{"accessKey":"committer","secretKey":"committer-secret","permissions":[{{"topic":"hot-topic","group":"allowed-group","perm":"WRITE"}}]}}
                ]}}"#
            ),
        )
        .unwrap();
    };
    write_acl("WRITE");
    let acl = acl_path.to_str().unwrap().to_string();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_ACL_FILE", acl.as_str())]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect messaging");

    fn signed<T>(header: String, request: &mut tonic::Request<T>) {
        request.metadata_mut().insert(
            "x-mq-authorization",
            header.parse().expect("metadata value"),
        );
    }

    let send = || SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "hot-topic".into(),
            }),
            body: b"hot-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: format!("hot-{}", mq_common::now_ms()),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };

    let mut first = tonic::Request::new(send());
    signed(auth_header("hot", "hot-secret", "h1"), &mut first);
    let sent = runtime
        .block_on(client.send_message(first))
        .expect("first send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    write_acl("READ");
    std::thread::sleep(Duration::from_millis(1200));
    let mut second = tonic::Request::new(send());
    signed(auth_header("hot", "hot-secret", "h2"), &mut second);
    let denied = runtime
        .block_on(client.send_message(second))
        .expect_err("reloaded ACL must drop WRITE");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let receipt = "denied-group\u{1}hot-topic\u{1}0\u{1}0".to_string();
    let mut denied_ack = tonic::Request::new(AckMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "denied-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "hot-topic".into(),
        }),
        entries: vec![AckMessageEntry {
            message_id: String::new(),
            receipt_handle: receipt,
            lite_topic: None,
        }],
    });
    signed(
        auth_header("grouped", "grouped-secret", "h3"),
        &mut denied_ack,
    );
    let denied = runtime
        .block_on(client.ack_message(denied_ack))
        .expect_err("group without permission cannot ack");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let offset_request = |group: &str| UpdateOffsetRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "hot-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        offset: 1,
    };
    let mut allowed_offset = tonic::Request::new(offset_request("allowed-group"));
    signed(
        auth_header("committer", "committer-secret", "h4"),
        &mut allowed_offset,
    );
    let updated = runtime
        .block_on(client.update_offset(allowed_offset))
        .expect("committer can commit")
        .into_inner();
    assert_eq!(updated.status.as_ref().unwrap().code, Code::Ok as i32);

    let mut denied_offset = tonic::Request::new(offset_request("denied-group"));
    signed(
        auth_header("committer", "committer-secret", "h5"),
        &mut denied_offset,
    );
    let denied = runtime
        .block_on(client.update_offset(denied_offset))
        .expect_err("other groups must be rejected");
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_receive_always_ends_with_status() {
    let dir = temp_dir("grpc-receive-status");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-status-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-status-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive))
        .expect("receive")
        .into_inner();
    let mut messages = 0;
    let mut last_status = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        match frame.content {
            Some(Content::Message(_)) => messages += 1,
            Some(Content::Status(status)) => {
                assert_eq!(status.code, Code::Ok as i32, "status: {}", status.message);
                last_status = Some(status);
            }
            _ => {}
        }
    }
    assert_eq!(messages, 0, "empty queue must not deliver messages");
    assert!(
        last_status.is_some(),
        "receive stream must end with a Status frame for 5.x clients"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_receive_long_polls_until_a_message_arrives() {
    let dir = temp_dir("grpc-long-poll");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "3000")]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut receiver = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect receiver");
    let mut sender = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect sender");

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-long-poll-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-long-poll-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let started = std::time::Instant::now();
    let handle = runtime.spawn(async move {
        let stream = receiver
            .receive_message(receive)
            .await
            .expect("receive")
            .into_inner();
        let mut stream = stream;
        let mut frames = Vec::new();
        while let Some(frame) = stream.message().await.expect("stream") {
            frames.push(frame);
        }
        frames
    });

    std::thread::sleep(std::time::Duration::from_millis(300));
    let sent = runtime
        .block_on(sender.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-long-poll-topic".into(),
                }),
                body: b"long-poll-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "long-poll-msg".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let frames = runtime.block_on(handle).expect("join receive");
    let elapsed = started.elapsed();
    let mut messages = 0;
    let mut status = None;
    for frame in frames {
        match frame.content {
            Some(Content::Message(_)) => messages += 1,
            Some(Content::Status(value)) => status = Some(value),
            _ => {}
        }
    }
    assert_eq!(
        messages, 1,
        "the parked receive must return the new message"
    );
    assert_eq!(status.expect("status frame").code, Code::Ok as i32);
    assert!(
        elapsed >= std::time::Duration::from_millis(250),
        "receive returned before the message existed: {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "receive waited for the full window instead of returning early: {elapsed:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_receive_long_poll_times_out_on_empty_queue() {
    let dir = temp_dir("grpc-long-poll-empty");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "300")]);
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

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-long-empty-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-long-empty-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let started = std::time::Instant::now();
    let frames = runtime.block_on(async move {
        let mut stream = client
            .receive_message(receive)
            .await
            .expect("receive")
            .into_inner();
        let mut frames = Vec::new();
        while let Some(frame) = stream.message().await.expect("stream") {
            frames.push(frame);
        }
        frames
    });
    let elapsed = started.elapsed();
    assert!(
        elapsed >= std::time::Duration::from_millis(250),
        "empty receive must hold for the window: {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "empty receive overran the window: {elapsed:?}"
    );
    let mut messages = 0;
    let mut status = None;
    for frame in frames {
        match frame.content {
            Some(Content::Message(_)) => messages += 1,
            Some(Content::Status(value)) => status = Some(value),
            _ => {}
        }
    }
    assert_eq!(messages, 0);
    assert_eq!(status.expect("status frame").code, Code::Ok as i32);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_delivery_attempt_grows_after_invisible_duration_change() {
    let dir = temp_dir("grpc-delivery-attempt");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let topic = "grpc-attempt-topic";
    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                body: b"attempt-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "attempt-msg".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = || ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "attempt-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let mut stream = runtime
        .block_on(client.receive_message(receive()))
        .expect("receive")
        .into_inner();
    let mut first = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            first = Some(message);
        }
    }
    let first = first.expect("first delivery");
    let properties = first.system_properties.as_ref().expect("properties");
    assert_eq!(properties.delivery_attempt, Some(1));
    let receipt = properties.receipt_handle.clone().expect("receipt handle");

    // A push consumer that returns FAILURE resets visibility through this API.
    let changed = runtime
        .block_on(
            client.change_invisible_duration(ChangeInvisibleDurationRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "attempt-group".into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                receipt_handle: receipt.clone(),
                invisible_duration: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 0,
                }),
                message_id: first.system_properties.as_ref().unwrap().message_id.clone(),
                lite_topic: None,
            }),
        )
        .expect("change invisible duration")
        .into_inner();
    assert_eq!(changed.status.unwrap().code, Code::Ok as i32);

    let mut stream = runtime
        .block_on(client.receive_message(receive()))
        .expect("receive again")
        .into_inner();
    let mut second = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            second = Some(message);
        }
    }
    let second = second.expect("redelivery");
    let properties = second.system_properties.as_ref().expect("properties");
    assert_eq!(
        properties.delivery_attempt,
        Some(2),
        "redelivery must report the second attempt"
    );

    let acked = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "attempt-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            entries: vec![AckMessageEntry {
                receipt_handle: properties.receipt_handle.clone().unwrap(),
                message_id: properties.message_id.clone(),
                lite_topic: None,
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(acked.status.unwrap().code, Code::Ok as i32);

    let mut stream = runtime
        .block_on(client.receive_message(receive()))
        .expect("receive after ack")
        .into_inner();
    let mut count = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            count += 1;
        }
    }
    assert_eq!(count, 0, "acked message must not be redelivered");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_forward_message_to_dlq_stores_it_in_dlq_topic() {
    let dir = temp_dir("grpc-dlq-forward");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let topic = "grpc-dlq-topic";
    let group = "grpc-dlq-group";
    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                body: b"dlq-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "dlq-msg".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = |read_topic: &str, read_group: &str| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: read_group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: read_topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let mut stream = runtime
        .block_on(client.receive_message(receive(topic, group)))
        .expect("receive")
        .into_inner();
    let mut delivered = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered = Some(message);
        }
    }
    let delivered = delivered.expect("original delivery");
    let properties = delivered.system_properties.as_ref().expect("properties");
    let receipt = properties.receipt_handle.clone().expect("receipt handle");

    let forwarded = runtime
        .block_on(client.forward_message_to_dead_letter_queue(
            ForwardMessageToDeadLetterQueueRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: group.into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                receipt_handle: receipt,
                message_id: properties.message_id.clone(),
                delivery_attempt: 3,
                max_delivery_attempts: 3,
                lite_topic: None,
            },
        ))
        .expect("forward to dlq")
        .into_inner();
    assert_eq!(forwarded.status.unwrap().code, Code::Ok as i32);

    // The client acks the original delivery after forwarding it.
    let acked = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: String::new(),
                name: group.into(),
            }),
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            entries: vec![AckMessageEntry {
                receipt_handle: properties.receipt_handle.clone().unwrap(),
                message_id: properties.message_id.clone(),
                lite_topic: None,
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(acked.status.unwrap().code, Code::Ok as i32);

    let dlq_topic = format!("%DLQ%{group}");
    let mut stream = runtime
        .block_on(client.receive_message(receive(&dlq_topic, group)))
        .expect("receive dlq")
        .into_inner();
    let mut dead = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            dead = Some(message);
        }
    }
    let dead = dead.expect("message in %DLQ%");
    assert_eq!(dead.body, b"dlq-body");
    let user_properties = dead.user_properties.clone();
    assert_eq!(
        user_properties.get("REAL_TOPIC").map(String::as_str),
        Some(topic),
        "DLQ message keeps REAL_TOPIC: {user_properties:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_message_group_round_trips() {
    let dir = temp_dir("grpc-message-group");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-group-topic".into(),
                }),
                body: b"group-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "group-msg".into(),
                    message_group: Some("group-1".into()),
                    trace_context: Some("trace-group-1".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-group-consumer".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-group-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive))
        .expect("receive")
        .into_inner();
    let mut delivered = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered = Some(message);
        }
    }
    let delivered = delivered.expect("delivery");
    let properties = delivered.system_properties.as_ref().expect("properties");
    assert_eq!(properties.message_group.as_deref(), Some("group-1"));
    assert_eq!(properties.message_type, MessageType::Fifo as i32);
    assert_eq!(properties.trace_context.as_deref(), Some("trace-group-1"));
    assert!(properties.delivery_timestamp.is_none());
    let digest = properties.body_digest.as_ref().expect("body digest");
    assert_eq!(digest.r#type, mq_broker::grpc::messaging::DigestType::Md5 as i32);
    assert_eq!(digest.checksum, "46BA90C568A3D48142FE703C9AFF2230");
    assert!(
        !delivered.user_properties.contains_key("MESSAGE_GROUP")
            && !delivered.user_properties.contains_key("__SHARDINGKEY")
            && !delivered.user_properties.contains_key("TRACE_CONTEXT"),
        "reserved properties must stay system properties"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_fifo_consumer_does_not_skip_an_invisible_head() {
    let dir = temp_dir("grpc-fifo-head");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_FIFO_GROUPS", "fifo-head-group")]);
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

    let topic = "fifo-head-topic";
    for seq in 0..2 {
        let sent = runtime
            .block_on(client.send_message(SendMessageRequest {
                messages: vec![Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: topic.into(),
                    }),
                    body: format!("fifo-{seq}").into_bytes(),
                    system_properties: Some(SystemProperties {
                        message_id: format!("fifo-id-{seq}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            }))
            .expect("send")
            .into_inner();
        assert_eq!(
            sent.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let receive = |group: &str| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let mut stream = runtime
        .block_on(client.receive_message(receive("fifo-head-group")))
        .expect("receive head")
        .into_inner();
    let mut head = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            head = Some(message);
        }
    }
    let head = head.expect("head delivery");
    assert_eq!(head.body, b"fifo-0");
    let properties = head.system_properties.as_ref().expect("properties");
    let receipt = properties.receipt_handle.clone().expect("receipt handle");

    // The head is invisible now; a FIFO consumer must not receive fifo-1.
    let mut stream = runtime
        .block_on(client.receive_message(receive("fifo-head-group")))
        .expect("second receive")
        .into_inner();
    let mut skipped = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            skipped += 1;
        }
    }
    assert_eq!(skipped, 0, "FIFO consumer must not skip the invisible head");

    // Releasing the head makes it deliverable again, still ahead of fifo-1.
    let changed = runtime
        .block_on(
            client.change_invisible_duration(ChangeInvisibleDurationRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: "fifo-head-group".into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                receipt_handle: receipt.clone(),
                invisible_duration: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 0,
                }),
                message_id: properties.message_id.clone(),
                lite_topic: None,
            }),
        )
        .expect("change invisible duration")
        .into_inner();
    assert_eq!(changed.status.unwrap().code, Code::Ok as i32);

    let mut stream = runtime
        .block_on(client.receive_message(receive("fifo-head-group")))
        .expect("redelivery")
        .into_inner();
    let mut redelivered = None;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            redelivered = Some(message);
        }
    }
    let redelivered = redelivered.expect("head redelivery");
    assert_eq!(redelivered.body, b"fifo-0");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_ack_keeps_the_commit_contiguous() {
    let dir = temp_dir("grpc-ack-contiguous");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    for seq in 0..3 {
        let request = SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-skip-topic".into(),
                }),
                body: format!("skip-{seq}").into_bytes(),
                system_properties: Some(SystemProperties {
                    message_id: format!("skip-id-{seq}"),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        };
        let response = runtime
            .block_on(client.send_message(request))
            .expect("send")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let receive = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-skip-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(receive))
        .expect("receive")
        .into_inner();
    let mut delivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            delivered.push(message);
        }
    }
    assert_eq!(delivered.len(), 3);

    // Ack offsets 0 and 2, leaving offset 1 unacked: the commit must stop at 1.
    let entries: Vec<AckMessageEntry> = delivered
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 1)
        .map(|(_, message)| {
            let system = message.system_properties.as_ref().unwrap();
            AckMessageEntry {
                message_id: system.message_id.clone(),
                receipt_handle: system.receipt_handle.clone().unwrap_or_default(),
                lite_topic: None,
            }
        })
        .collect();
    let ack = AckMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-topic".into(),
        }),
        entries,
    };
    runtime
        .block_on(client.ack_message(ack))
        .expect("ack")
        .into_inner();
    // 5.5.1 requires receive invisible time >= 10s, so make the unacked message
    // visible immediately through ChangeInvisibleDuration(0) instead of sleeping.
    let unacked = delivered[1].system_properties.as_ref().unwrap();
    let change = ChangeInvisibleDurationRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-topic".into(),
        }),
        receipt_handle: unacked.receipt_handle.clone().unwrap_or_default(),
        invisible_duration: Some(prost_types::Duration {
            seconds: 0,
            nanos: 0,
        }),
        message_id: unacked.message_id.clone(),
        lite_topic: None,
    };
    let changed = runtime
        .block_on(client.change_invisible_duration(change))
        .expect("change invisible duration")
        .into_inner();
    assert_eq!(changed.status.as_ref().unwrap().code, Code::Ok as i32);

    let again = ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-skip-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-skip-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 8,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let mut stream = runtime
        .block_on(client.receive_message(again))
        .expect("receive again")
        .into_inner();
    let mut redelivered = Vec::new();
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            redelivered.push(message.body);
        }
    }
    assert_eq!(
        redelivered.first().map(Vec::as_slice),
        Some(b"skip-1".as_slice()),
        "unacked offset must be redelivered first: {redelivered:?}"
    );
    assert!(!redelivered.iter().any(|body| body == b"skip-0"));

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_validation_codes_match_rocketmq_5_5_1() {
    let dir = temp_dir("grpc-validation-codes");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let send = |topic: &str, tag: Option<&str>, delivery: Option<prost_types::Timestamp>| {
        SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                body: b"validation-body".to_vec(),
                system_properties: Some(SystemProperties {
                    tag: tag.map(str::to_string),
                    delivery_timestamp: delivery,
                    message_id: "grpc-validation-id".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }
    };

    // System topic -> ILLEGAL_TOPIC.
    let response = runtime
        .block_on(client.send_message(send("TBW102", None, None)))
        .expect("send system topic")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::IllegalTopic as i32
    );

    // Tag with '|' -> ILLEGAL_MESSAGE_TAG.
    let response = runtime
        .block_on(client.send_message(send("grpc-valid-topic", Some("a|b"), None)))
        .expect("send bad tag")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::IllegalMessageTag as i32
    );
    assert_eq!(
        response.status.as_ref().unwrap().message,
        "tag cannot contain '|'"
    );

    // Delay beyond one day -> ILLEGAL_DELIVERY_TIME.
    let now_ms = mq_common::now_ms();
    let response = runtime
        .block_on(client.send_message(send(
            "grpc-valid-topic",
            None,
            Some(prost_types::Timestamp {
                seconds: now_ms / 1000 + 2 * 86_400,
                nanos: 0,
            }),
        )))
        .expect("send too-far delay")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::IllegalDeliveryTime as i32
    );

    // Visible valid send so the topic/queue exists for receive checks.
    let response = runtime
        .block_on(client.send_message(send("grpc-valid-topic", None, None)))
        .expect("send valid")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = |group: &str, invisible_secs: i64| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-valid-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: invisible_secs,
            nanos: 0,
        }),
        auto_renew: false,
    };

    // Receive invisible time below the 5.5.1 minimum (10s).
    let mut stream = runtime
        .block_on(client.receive_message(receive("grpc-valid-group", 1)))
        .expect("receive short invisible")
        .into_inner();
    let mut saw_invisible_code = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::IllegalInvisibleTime as i32);
            assert_eq!(status.message, "the invisibleTime is too small. min is 10000");
            saw_invisible_code = true;
        }
    }
    assert!(saw_invisible_code, "expected ILLEGAL_INVISIBLE_TIME status");

    // Receive invisible time above the 5.5.1 maximum (12h).
    let mut stream = runtime
        .block_on(client.receive_message(receive("grpc-valid-group", 13 * 3600)))
        .expect("receive long invisible")
        .into_inner();
    let mut saw_invisible_large = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::IllegalInvisibleTime as i32);
            assert_eq!(
                status.message,
                "the invisibleTime is too large. max is 43200000"
            );
            saw_invisible_large = true;
        }
    }
    assert!(saw_invisible_large, "expected large ILLEGAL_INVISIBLE_TIME");

    // 5.5.1 FilterAPI: SQL with an empty expression is rejected.
    let mut sql_empty = receive("grpc-valid-group", 60);
    sql_empty.filter_expression = Some(FilterExpression {
        r#type: FilterType::Sql as i32,
        expression: String::new(),
    });
    let mut stream = runtime
        .block_on(client.receive_message(sql_empty))
        .expect("receive sql empty")
        .into_inner();
    let mut saw_filter_error = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::IllegalFilterExpression as i32);
            assert_eq!(status.message, "Expression can't be null! SQL92");
            saw_filter_error = true;
        }
    }
    assert!(saw_filter_error, "expected ILLEGAL_FILTER_EXPRESSION");

    // System consumer group -> ILLEGAL_CONSUMER_GROUP.
    let mut stream = runtime
        .block_on(client.receive_message(receive("CID_RMQ_SYS_test", 60)))
        .expect("receive system group")
        .into_inner();
    let mut saw_group_code = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::IllegalConsumerGroup as i32);
            saw_group_code = true;
        }
    }
    assert!(saw_group_code, "expected ILLEGAL_CONSUMER_GROUP status");

    // Invalid receipt handle -> INVALID_RECEIPT_HANDLE.
    let ack = AckMessageRequest {
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-valid-group".into(),
        }),
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-valid-topic".into(),
        }),
        entries: vec![AckMessageEntry {
            message_id: "missing".into(),
            receipt_handle: "bogus".into(),
            lite_topic: None,
        }],
    };
    let response = runtime
        .block_on(client.ack_message(ack))
        .expect("ack invalid handle")
        .into_inner();
    assert_eq!(
        response.entries[0].status.as_ref().unwrap().code,
        Code::InvalidReceiptHandle as i32
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::InvalidReceiptHandle as i32,
        "5.5.1 derives the AckMessage top-level status from entry codes"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_async_acks_deliver_every_message() {
    use std::collections::HashSet;

    let dir = temp_dir("grpc-async-acks");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let mut client = runtime
        .block_on(MessagingServiceClient::connect(format!(
            "http://127.0.0.1:{grpc}"
        )))
        .expect("connect grpc");

    let topic = "grpc-async-topic";
    let group = "grpc-async-group";
    const TOTAL: usize = 3000;
    for batch in 0..10 {
        let messages = (0..300)
            .map(|index| {
                let seq = batch * 300 + index;
                Message {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: topic.into(),
                    }),
                    body: b"async-ack-body".to_vec(),
                    system_properties: Some(SystemProperties {
                        message_id: format!("async-id-{seq}"),
                        queue_id: seq % 4,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
            })
            .collect();
        let response = runtime
            .block_on(client.send_message(SendMessageRequest { messages }))
            .expect("send")
            .into_inner();
        assert!(response
            .entries
            .iter()
            .all(|entry| entry.status.as_ref().unwrap().code == Code::Ok as i32));
    }

    let receive = || ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 32,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut received: HashSet<(i32, i64)> = HashSet::new();
    while received.len() < TOTAL && Instant::now() < deadline {
        let mut stream = runtime
            .block_on(client.receive_message(receive()))
            .expect("receive")
            .into_inner();
        let mut batch = Vec::new();
        while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
            if let Some(Content::Message(message)) = frame.content {
                batch.push(message);
            }
        }
        if batch.is_empty() {
            runtime.block_on(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
            });
            continue;
        }
        let entries: Vec<AckMessageEntry> = batch
            .iter()
            .map(|message| {
                let system = message.system_properties.as_ref().unwrap();
                AckMessageEntry {
                    message_id: system.message_id.clone(),
                    receipt_handle: system.receipt_handle.clone().unwrap_or_default(),
                    lite_topic: None,
                }
            })
            .collect();
        for message in &batch {
            let system = message.system_properties.as_ref().unwrap();
            received.insert((system.queue_id, system.queue_offset.unwrap_or(-1)));
        }
        let mut ack_client = client.clone();
        runtime.spawn(async move {
            let _ = ack_client
                .ack_message(AckMessageRequest {
                    group: Some(Resource {
                        resource_namespace: String::new(),
                        name: group.into(),
                    }),
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: topic.into(),
                    }),
                    entries,
                })
                .await;
        });
    }

    let per_queue: Vec<usize> = (0..4)
        .map(|queue| received.iter().filter(|(q, _)| *q == queue).count())
        .collect();
    assert_eq!(
        received.len(),
        TOTAL,
        "async ack deliveries must cover every message, per_queue={per_queue:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_send_validation_codes_match_5_5_1() {
    use std::collections::HashMap;

    let dir = temp_dir("grpc-send-validation");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(&dir, &[]);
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

    let request = |body: &[u8],
                   system: SystemProperties,
                   user: HashMap<String, String>,
                   topic: &str| SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            user_properties: user,
            body: body.to_vec(),
            system_properties: Some(system),
        }],
    };
    let send = |runtime: &tokio::runtime::Runtime,
                client: &mut MessagingServiceClient<tonic::transport::Channel>,
                req: SendMessageRequest| {
        runtime
            .block_on(client.send_message(req))
            .expect("send")
            .into_inner()
    };

    // Empty body -> MESSAGE_BODY_EMPTY.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"",
            SystemProperties {
                message_id: "v-empty-body".into(),
                ..Default::default()
            },
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::MessageBodyEmpty as i32
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::MessageBodyEmpty as i32,
        "5.5.1 reports the first send validation error at response level"
    );
    assert!(
        resp.entries.is_empty(),
        "5.5.1 returns no entries for a validation failure"
    );

    // Queue index out of range fails at broker append: top-level error, no entries.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-bad-queue".into(),
                queue_id: 99,
                ..Default::default()
            },
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::InternalServerError as i32
    );
    assert!(resp.entries.is_empty());

    // Empty message id -> ILLEGAL_MESSAGE_ID.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties::default(),
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::IllegalMessageId as i32
    );

    // Reserved user property -> ILLEGAL_MESSAGE_PROPERTY_KEY.
    let mut user = HashMap::new();
    user.insert("KEYS".to_string(), "x".to_string());
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-reserved".into(),
                ..Default::default()
            },
            user,
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::IllegalMessagePropertyKey as i32
    );

    // Illegal lite topic -> ILLEGAL_LITE_TOPIC.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-bad-lite".into(),
                lite_topic: Some("bad lite!".into()),
                ..Default::default()
            },
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::IllegalLiteTopic as i32
    );

    // More than 128 user properties -> MESSAGE_PROPERTIES_TOO_LARGE.
    let user: HashMap<String, String> = (0..129)
        .map(|index| (format!("p{index}"), "v".to_string()))
        .collect();
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-many-props".into(),
                ..Default::default()
            },
            user,
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::MessagePropertiesTooLarge as i32
    );

    // Transaction + delivery timestamp -> BAD_REQUEST.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-tx-delay".into(),
                message_type: MessageType::Transaction as i32,
                delivery_timestamp: Some(prost_types::Timestamp {
                    seconds: mq_common::now_ms() / 1_000 + 10,
                    nanos: 0,
                }),
                ..Default::default()
            },
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    // Transaction recovery beyond 1h -> BAD_REQUEST.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-tx-recovery".into(),
                message_type: MessageType::Transaction as i32,
                orphaned_transaction_recovery_duration: Some(prost_types::Duration {
                    seconds: 7_200,
                    nanos: 0,
                }),
                ..Default::default()
            },
            HashMap::new(),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::BadRequest as i32
    );

    // Empty request -> MESSAGE_CORRUPTED.
    let resp = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: Vec::new(),
        }))
        .expect("send empty")
        .into_inner();
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::MessageCorrupted as i32
    );

    // Mixed topics -> MESSAGE_CORRUPTED.
    let message = |topic: &str, id: &str| Message {
        topic: Some(Resource {
            resource_namespace: String::new(),
            name: topic.into(),
        }),
        body: b"body".to_vec(),
        system_properties: Some(SystemProperties {
            message_id: id.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let resp = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![
                message("grpc-send-validation-topic", "v-mixed-a"),
                message("grpc-send-validation-topic-2", "v-mixed-b"),
            ],
        }))
        .expect("send mixed")
        .into_inner();
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::MessageCorrupted as i32
    );

    // A fully valid message still succeeds.
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"body",
            SystemProperties {
                message_id: "v-valid".into(),
                tag: Some("ok".into()),
                keys: vec!["v-valid-key".into()],
                ..Default::default()
            },
            HashMap::from([("custom".to_string(), "value".to_string())]),
            "grpc-send-validation-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    // GZIP body encoding is flagged for consumers (MessageSysFlag bit 0x1).
    let resp = send(
        &runtime,
        &mut client,
        request(
            b"gzip-body",
            SystemProperties {
                message_id: "v-gzip".into(),
                body_encoding: mq_broker::grpc::messaging::Encoding::Gzip as i32,
                ..Default::default()
            },
            HashMap::new(),
            "grpc-encoding-topic",
        ),
    );
    assert_eq!(
        resp.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let mut stream = runtime
        .block_on(client.receive_message(ReceiveMessageRequest {
            long_polling_timeout: None,
            attempt_id: String::new(),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-encoding-group".into(),
            }),
            message_queue: Some(MessageQueue {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-encoding-topic".into(),
                }),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 1,
            invisible_duration: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            auto_renew: false,
        }))
        .expect("receive gzip")
        .into_inner();
    let mut saw_gzip = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(message)) = frame.content {
            let system = message.system_properties.as_ref().unwrap();
            assert_eq!(
                system.body_encoding,
                mq_broker::grpc::messaging::Encoding::Gzip as i32
            );
            assert_eq!(message.body, b"gzip-body");
            saw_gzip = true;
        }
    }
    assert!(saw_gzip, "expected the GZIP message");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_receive_polling_errors_and_auto_renew_match_5_5_1() {
    let dir = temp_dir("grpc-polling-errors");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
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

    let receive = |auto_renew: bool, invisible_secs: i64| ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-poll-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-poll-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: invisible_secs,
            nanos: 0,
        }),
        auto_renew,
    };

    // v5.2.2 with a 100ms deadline -> ILLEGAL_POLLING_TIME.
    let mut req = tonic::Request::new(receive(false, 60));
    req.metadata_mut()
        .insert("grpc-timeout", "100m".parse().unwrap());
    req.metadata_mut()
        .insert("x-mq-client-version", "5.2.2".parse().unwrap());
    let mut stream = runtime
        .block_on(client.receive_message(req))
        .expect("receive short deadline")
        .into_inner();
    let mut saw_polling = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::IllegalPollingTime as i32);
            saw_polling = true;
        }
    }
    assert!(saw_polling, "expected ILLEGAL_POLLING_TIME");

    // Pre-5.0.3 (or missing header) -> BAD_REQUEST.
    let mut req = tonic::Request::new(receive(false, 60));
    req.metadata_mut()
        .insert("grpc-timeout", "100m".parse().unwrap());
    let mut stream = runtime
        .block_on(client.receive_message(req))
        .expect("receive old client")
        .into_inner();
    let mut saw_bad = false;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Status(status)) = frame.content {
            assert_eq!(status.code, Code::BadRequest as i32);
            saw_bad = true;
        }
    }
    assert!(saw_bad, "expected BAD_REQUEST for old client version");

    // auto_renew accepts a short invisible_duration and uses the 60s default.
    let send = SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-poll-topic".into(),
            }),
            body: b"auto-renew-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: "auto-renew-1".into(),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let sent = runtime
        .block_on(client.send_message(send))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let mut stream = runtime
        .block_on(client.receive_message(receive(true, 1)))
        .expect("receive auto renew")
        .into_inner();
    let mut delivered = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            delivered += 1;
        }
    }
    assert_eq!(delivered, 1, "auto_renew receive must deliver the message");
    let mut stream = runtime
        .block_on(client.receive_message(receive(true, 1)))
        .expect("receive auto renew again")
        .into_inner();
    let mut repeated = 0;
    while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
        if let Some(Content::Message(_)) = frame.content {
            repeated += 1;
        }
    }
    assert_eq!(repeated, 0, "auto_renew uses the 60s default invisible time");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_max_attempts_moves_message_to_dlq() {
    let dir = temp_dir("grpc-max-attempts");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) = spawn_broker_retry(
        &dir,
        &[
            ("MQ_GRPC_LONG_POLL_MS", "200"),
            ("MQ_GRPC_MAX_ATTEMPTS", "2"),
        ],
    );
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

    let topic = "grpc-max-attempts-topic";
    let group = "grpc-max-attempts-group";
    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                body: b"dlq-by-attempts".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "grpc-max-attempts-1".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    let receive = || ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: group.into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let recv_once = |runtime: &tokio::runtime::Runtime,
                     client: &mut MessagingServiceClient<tonic::transport::Channel>,
                     request: ReceiveMessageRequest| {
        let mut stream = runtime
            .block_on(client.receive_message(request))
            .expect("receive")
            .into_inner();
        let mut messages = Vec::new();
        while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
            if let Some(Content::Message(message)) = frame.content {
                messages.push(message);
            }
        }
        messages
    };
    let make_visible = |runtime: &tokio::runtime::Runtime,
                        client: &mut MessagingServiceClient<tonic::transport::Channel>,
                        message: &Message| {
        let system = message.system_properties.as_ref().unwrap();
        let response = runtime
            .block_on(client.change_invisible_duration(ChangeInvisibleDurationRequest {
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: group.into(),
                }),
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: topic.into(),
                }),
                receipt_handle: system.receipt_handle.clone().unwrap_or_default(),
                invisible_duration: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 0,
                }),
                message_id: system.message_id.clone(),
                lite_topic: None,
            }))
            .expect("change invisible")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    };

    // maxAttempts=2: two deliveries, then the third scan moves it to DLQ.
    let first = recv_once(&runtime, &mut client, receive());
    assert_eq!(first.len(), 1, "first delivery");
    make_visible(&runtime, &mut client, &first[0]);
    let second = recv_once(&runtime, &mut client, receive());
    assert_eq!(second.len(), 1, "second delivery");
    make_visible(&runtime, &mut client, &second[0]);
    let third = recv_once(&runtime, &mut client, receive());
    assert!(
        third.is_empty(),
        "message exceeding maxAttempts must not be delivered again"
    );

    // The copy must exist in %DLQ%<group>.
    let consumer = Consumer::new("dlq-inspect", vec![])
        .with_broker(format!("127.0.0.1:{remoting}"));
    let dlq_topic = format!("%DLQ%{group}");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut found = None;
    while Instant::now() < deadline {
        let result = runtime
            .block_on(consumer.pull(&dlq_topic, 0, 0, 32))
            .expect("pull dlq");
        if let Some(message) = result
            .messages
            .into_iter()
            .find(|message| &message.body[..] == b"dlq-by-attempts")
        {
            found = Some(message);
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(found.is_some(), "over-attempted message must be in DLQ");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_delay_message_reports_type_and_due_time() {
    let dir = temp_dir("grpc-delay-roundtrip");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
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

    let due_ms = mq_common::now_ms() + 1_000;
    let sent = runtime
        .block_on(client.send_message(SendMessageRequest {
            messages: vec![Message {
                topic: Some(Resource {
                    resource_namespace: String::new(),
                    name: "grpc-delay-roundtrip-topic".into(),
                }),
                body: b"delay-body".to_vec(),
                system_properties: Some(SystemProperties {
                    message_id: "grpc-delay-roundtrip-1".into(),
                    delivery_timestamp: Some(prost_types::Timestamp {
                        seconds: due_ms / 1_000,
                        nanos: ((due_ms % 1_000) * 1_000_000) as i32,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }],
        }))
        .expect("send")
        .into_inner();
    assert_eq!(
        sent.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    assert!(!sent.entries[0].recall_handle.is_empty());

    let receive = || ReceiveMessageRequest {
        long_polling_timeout: None,
        attempt_id: String::new(),
        group: Some(Resource {
            resource_namespace: String::new(),
            name: "grpc-delay-roundtrip-group".into(),
        }),
        message_queue: Some(MessageQueue {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-delay-roundtrip-topic".into(),
            }),
            id: 0,
            ..Default::default()
        }),
        filter_expression: None,
        batch_size: 1,
        invisible_duration: Some(prost_types::Duration {
            seconds: 60,
            nanos: 0,
        }),
        auto_renew: false,
    };
    let deadline = Instant::now() + Duration::from_secs(12);
    let delivered = loop {
        let mut stream = runtime
            .block_on(client.receive_message(receive()))
            .expect("receive")
            .into_inner();
        let mut found = None;
        while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
            if let Some(Content::Message(message)) = frame.content {
                found = Some(message);
            }
        }
        if let Some(message) = found {
            break message;
        }
        assert!(Instant::now() < deadline, "delayed message was not delivered");
        std::thread::sleep(Duration::from_millis(50));
    };
    let properties = delivered.system_properties.as_ref().unwrap();
    assert_eq!(properties.message_type, MessageType::Delay as i32);
    let delivery = properties
        .delivery_timestamp
        .as_ref()
        .expect("delay delivery timestamp");
    let delivery_ms = delivery.seconds * 1_000 + i64::from(delivery.nanos) / 1_000_000;
    assert_eq!(delivery_ms, due_ms);
    assert!(
        !delivered.user_properties.contains_key("TIMER_DELIVER_MS")
            && !delivered.user_properties.contains_key("DELAY_LEVEL"),
        "delay metadata must stay system-side"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_topic_message_type_limits_accepted_types() {
    let dir = temp_dir("grpc-topic-message-type");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_DEFAULT_TOPIC_MESSAGE_TYPE", "NORMAL")]);
    create_topic_with_attributes(remoting, "grpc-typed-fifo-topic", "+message.type=FIFO");
    create_topic_with_attributes(remoting, "grpc-typed-normal-topic", "+message.type=NORMAL");
    create_topic_with_attributes(remoting, "grpc-typed-priority-topic", "+message.type=PRIORITY");
    create_topic_with_attributes(remoting, "grpc-typed-lite-topic", "+message.type=LITE");
    create_topic_with_attributes(remoting, "grpc-admin-default-topic", "");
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

    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-typed-fifo-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Fifo as i32]
    );
    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-typed-normal-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Normal as i32]
    );
    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-admin-default-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route admin default")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Normal as i32],
        "UPDATE_AND_CREATE_TOPIC without attributes defaults to NORMAL"
    );

    let make_send = |topic: &str, id: &str, group: Option<&str>| SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            body: b"typed-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                message_group: group.map(str::to_string),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let send = |runtime: &tokio::runtime::Runtime,
                client: &mut MessagingServiceClient<tonic::transport::Channel>,
                request: SendMessageRequest| {
        runtime
            .block_on(client.send_message(request))
            .expect("send")
            .into_inner()
    };
    let make_priority = |topic: &str, id: &str, priority: i32| SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            body: b"typed-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                priority: Some(priority),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let make_lite = |topic: &str, id: &str, lite_topic: &str| SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: topic.into(),
            }),
            body: b"typed-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                lite_topic: Some(lite_topic.into()),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let receive_one = |runtime: &tokio::runtime::Runtime,
                       client: &mut MessagingServiceClient<tonic::transport::Channel>,
                       topic: &str,
                       group: &str| {
        let mut stream = runtime
            .block_on(client.receive_message(ReceiveMessageRequest {
                long_polling_timeout: None,
                attempt_id: String::new(),
                group: Some(Resource {
                    resource_namespace: String::new(),
                    name: group.into(),
                }),
                message_queue: Some(MessageQueue {
                    topic: Some(Resource {
                        resource_namespace: String::new(),
                        name: topic.into(),
                    }),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                auto_renew: false,
            }))
            .expect("receive")
            .into_inner();
        let mut delivered = None;
        while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
            if let Some(Content::Message(message)) = frame.content {
                delivered = Some(message);
            }
        }
        delivered.expect("message delivery")
    };

    // FIFO topic rejects NORMAL, accepts FIFO.
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-fifo-topic", "typed-normal-on-fifo", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-fifo-topic", "typed-fifo", Some("g1")),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    // NORMAL topic rejects FIFO, accepts NORMAL.
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-normal-topic", "typed-fifo-on-normal", Some("g1")),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-normal-topic", "typed-normal", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    // Admin-created topic without attributes is NORMAL: FIFO must be rejected.
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-admin-default-topic", "default-fifo", Some("g1")),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-admin-default-topic", "default-normal", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    // Auto-created (send/route) topic also defaults to NORMAL; this test
    // overrides MQ_DEFAULT_TOPIC_MESSAGE_TYPE to NORMAL.
    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-auto-default-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route auto default")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Normal as i32],
        "auto-created topic defaults to NORMAL"
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-auto-default-topic", "auto-default-fifo", Some("g1")),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-auto-default-topic", "auto-default-normal", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );

    // PRIORITY topic: normal/FIFO rejected, priority accepted and maps queue.
    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-typed-priority-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route priority")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Priority as i32]
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-priority-topic", "typed-normal-on-priority", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_priority("grpc-typed-priority-topic", "typed-priority", 3),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let priority_message = receive_one(
        &runtime,
        &mut client,
        "grpc-typed-priority-topic",
        "grpc-typed-priority-group",
    );
    let priority_properties = priority_message.system_properties.as_ref().unwrap();
    assert_eq!(priority_properties.message_type, MessageType::Priority as i32);
    assert_eq!(priority_properties.priority, Some(3));
    assert_eq!(priority_properties.queue_id, 3);

    // LITE topic: normal rejected, lite accepted and round-trips lite_topic.
    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "grpc-typed-lite-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("route lite")
        .into_inner();
    assert_eq!(
        route.message_queues[0].accept_message_types,
        vec![MessageType::Lite as i32]
    );
    let response = send(
        &runtime,
        &mut client,
        make_send("grpc-typed-lite-topic", "typed-normal-on-lite", None),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::MessagePropertyConflictWithType as i32
    );
    let response = send(
        &runtime,
        &mut client,
        make_lite("grpc-typed-lite-topic", "typed-lite", "lite-1"),
    );
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let lite_message = receive_one(
        &runtime,
        &mut client,
        "grpc-typed-lite-topic",
        "grpc-typed-lite-group",
    );
    let lite_properties = lite_message.system_properties.as_ref().unwrap();
    assert_eq!(lite_properties.message_type, MessageType::Lite as i32);
    assert_eq!(lite_properties.lite_topic.as_deref(), Some("lite-1"));

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_lite_consumer_filters_subscribed_lite_topics() {
    let dir = temp_dir("grpc-lite-consumer");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
    create_topic_with_attributes(
        remoting,
        "grpc-lite-consumer-topic",
        "+message.type=LITE",
    );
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
    let with_client_id = |payload| {
        let mut request = tonic::Request::new(payload);
        request
            .metadata_mut()
            .insert("x-mq-client-id", "lite-client".parse().unwrap());
        request
    };
    let group = || Resource {
        resource_namespace: String::new(),
        name: "grpc-lite-consumer-group".into(),
    };
    let topic = || Resource {
        resource_namespace: String::new(),
        name: "grpc-lite-consumer-topic".into(),
    };

    register_settings(
        &runtime,
        &mut client,
        "lite-client",
        ClientType::LiteSimpleConsumer as i32,
    );
    let heartbeat = runtime
        .block_on(client.heartbeat(with_client_id(HeartbeatRequest {
            group: Some(group()),
            client_type: ClientType::LiteSimpleConsumer as i32,
        })))
        .expect("heartbeat")
        .into_inner();
    assert_eq!(heartbeat.status.as_ref().unwrap().code, Code::Ok as i32);

    let send_lite = |id: &str, lite_topic: &str| SendMessageRequest {
        messages: vec![Message {
            topic: Some(topic()),
            body: b"lite-body".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                lite_topic: Some(lite_topic.into()),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    for (id, lite_topic) in [("lite-a-msg", "lite-a"), ("lite-b-msg", "lite-b")] {
        let response = runtime
            .block_on(client.send_message(send_lite(id, lite_topic)))
            .expect("send lite")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let sync = |topic_set: Vec<String>| {
        SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::CompleteAdd as i32,
            topic: Some(topic()),
            group: Some(group()),
            lite_topic_set: topic_set,
            version: Some(1),
            offset_option: None,
        }
    };
    let synced = runtime
        .block_on(client.sync_lite_subscription(sync(vec!["lite-a".into()])))
        .expect("sync lite")
        .into_inner();
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);

    let receive = || {
        let mut request = tonic::Request::new(ReceiveMessageRequest {
            long_polling_timeout: None,
            attempt_id: String::new(),
            group: Some(group()),
            message_queue: Some(MessageQueue {
                topic: Some(topic()),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 2,
            invisible_duration: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            auto_renew: false,
        });
        request
            .metadata_mut()
            .insert("x-mq-client-id", "lite-client".parse().unwrap());
        request
    };
    let collect_messages = |runtime: &tokio::runtime::Runtime,
                            client: &mut MessagingServiceClient<tonic::transport::Channel>,
                            request: tonic::Request<ReceiveMessageRequest>| {
        let mut stream = runtime
            .block_on(client.receive_message(request))
            .expect("receive")
            .into_inner();
        let mut messages = Vec::new();
        while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
            if let Some(Content::Message(message)) = frame.content {
                messages.push(message);
            }
        }
        messages
    };

    let first_batch = collect_messages(&runtime, &mut client, receive());
    assert_eq!(
        first_batch.len(),
        1,
        "unsubscribed lite topic must not be delivered"
    );
    let first = &first_batch[0];
    assert_eq!(
        first
            .system_properties
            .as_ref()
            .unwrap()
            .lite_topic
            .as_deref(),
        Some("lite-a")
    );
    let first_properties = first.system_properties.as_ref().unwrap();
    let ack = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(group()),
            topic: Some(topic()),
            entries: vec![AckMessageEntry {
                message_id: first_properties.message_id.clone(),
                receipt_handle: first_properties.receipt_handle.clone().unwrap_or_default(),
                lite_topic: Some("lite-a".into()),
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(ack.status.as_ref().unwrap().code, Code::Ok as i32);

    let synced = runtime
        .block_on(client.sync_lite_subscription(sync(vec![
            "lite-a".into(),
            "lite-b".into(),
        ])))
        .expect("sync lite again")
        .into_inner();
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);
    let response = runtime
        .block_on(client.send_message(send_lite("lite-c-msg", "lite-b")))
        .expect("send lite c")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let second_batch = collect_messages(&runtime, &mut client, receive());
    assert_eq!(
        second_batch.len(),
        2,
        "LMQ offset must preserve the earlier unsubscribed lite message"
    );
    for message in &second_batch {
        assert_eq!(
            message
                .system_properties
                .as_ref()
                .unwrap()
                .lite_topic
                .as_deref(),
            Some("lite-b")
        );
    }

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_lite_lmq_isolated_by_bind_topic() {
    let dir = temp_dir("grpc-lite-lmq-iso");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
    create_topic_with_attributes(remoting, "grpc-lite-iso-topic-a", "+message.type=LITE");
    create_topic_with_attributes(remoting, "grpc-lite-iso-topic-b", "+message.type=LITE");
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
    let group = "grpc-lite-iso-group";
    let with_metadata = |payload| {
        let mut request = tonic::Request::new(payload);
        request
            .metadata_mut()
            .insert("x-mq-client-id", "lite-iso-client".parse().unwrap());
        request
    };
    let topic_resource = |name: &str| Resource {
        resource_namespace: String::new(),
        name: name.into(),
    };
    register_settings(
        &runtime,
        &mut client,
        "lite-iso-client",
        ClientType::LiteSimpleConsumer as i32,
    );
    let heartbeat = runtime
        .block_on(client.heartbeat(with_metadata(HeartbeatRequest {
            group: Some(topic_resource(group)),
            client_type: ClientType::LiteSimpleConsumer as i32,
        })))
        .expect("heartbeat")
        .into_inner();
    assert_eq!(heartbeat.status.as_ref().unwrap().code, Code::Ok as i32);

    let send_lite = |topic: &str, id: &str, lite: &str, body: &[u8]| SendMessageRequest {
        messages: vec![Message {
            topic: Some(topic_resource(topic)),
            body: body.to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                lite_topic: Some(lite.into()),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    for request in [
        send_lite("grpc-lite-iso-topic-a", "iso-a", "lite-a", b"a-1"),
        send_lite("grpc-lite-iso-topic-b", "iso-b", "lite-a", b"b-1"),
    ] {
        let response = runtime
            .block_on(client.send_message(request))
            .expect("send lite")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }
    let sync = |runtime: &tokio::runtime::Runtime,
                client: &mut MessagingServiceClient<tonic::transport::Channel>,
                topic: &str,
                set: Vec<String>| {
        let request = SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::CompleteAdd as i32,
            topic: Some(topic_resource(topic)),
            group: Some(topic_resource(group)),
            lite_topic_set: set,
            version: Some(1),
            offset_option: None,
        };
        runtime
            .block_on(client.sync_lite_subscription(request))
            .expect("sync lite")
            .into_inner()
    };
    assert_eq!(
        sync(&runtime, &mut client, "grpc-lite-iso-topic-a", vec!["lite-a".into()])
            .status
            .as_ref()
            .unwrap()
            .code,
        Code::Ok as i32
    );
    assert_eq!(
        sync(&runtime, &mut client, "grpc-lite-iso-topic-b", vec!["lite-a".into()])
            .status
            .as_ref()
            .unwrap()
            .code,
        Code::Ok as i32
    );

    let receive = |topic: &str| {
        let mut request = tonic::Request::new(ReceiveMessageRequest {
            long_polling_timeout: None,
            attempt_id: String::new(),
            group: Some(topic_resource(group)),
            message_queue: Some(MessageQueue {
                topic: Some(topic_resource(topic)),
                id: 0,
                ..Default::default()
            }),
            filter_expression: None,
            batch_size: 1,
            invisible_duration: Some(prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            auto_renew: false,
        });
        request
            .metadata_mut()
            .insert("x-mq-client-id", "lite-iso-client".parse().unwrap());
        request
    };
    let receive_one = |runtime: &tokio::runtime::Runtime,
                       client: &mut MessagingServiceClient<tonic::transport::Channel>,
                       topic: &str| {
        let deadline = Instant::now() + Duration::from_secs(6);
        loop {
            let mut stream = runtime
                .block_on(client.receive_message(receive(topic)))
                .expect("receive")
                .into_inner();
            let mut found = None;
            while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
                if let Some(Content::Message(message)) = frame.content {
                    found = Some(message);
                }
            }
            if let Some(message) = found {
                return message;
            }
            assert!(Instant::now() < deadline, "lite message not delivered");
        }
    };
    let ack = |runtime: &tokio::runtime::Runtime,
               client: &mut MessagingServiceClient<tonic::transport::Channel>,
               topic: &str,
               message: &Message| {
        let properties = message.system_properties.as_ref().unwrap();
        let response = runtime
            .block_on(client.ack_message(AckMessageRequest {
                group: Some(topic_resource(group)),
                topic: Some(topic_resource(topic)),
                entries: vec![AckMessageEntry {
                    message_id: properties.message_id.clone(),
                    receipt_handle: properties.receipt_handle.clone().unwrap_or_default(),
                    lite_topic: properties.lite_topic.clone(),
                }],
            }))
            .expect("ack")
            .into_inner();
        assert_eq!(response.status.as_ref().unwrap().code, Code::Ok as i32);
    };

    // Same lite topic under two bind topics: LMQ queues and offsets must be isolated.
    let message_a = receive_one(&runtime, &mut client, "grpc-lite-iso-topic-a");
    assert_eq!(message_a.body, b"a-1");
    assert_eq!(
        message_a.topic.as_ref().unwrap().name,
        "grpc-lite-iso-topic-a"
    );
    assert_eq!(
        message_a
            .system_properties
            .as_ref()
            .unwrap()
            .lite_topic
            .as_deref(),
        Some("lite-a")
    );
    ack(&runtime, &mut client, "grpc-lite-iso-topic-a", &message_a);
    let message_b = receive_one(&runtime, &mut client, "grpc-lite-iso-topic-b");
    assert_eq!(message_b.body, b"b-1");
    assert_eq!(
        message_b.topic.as_ref().unwrap().name,
        "grpc-lite-iso-topic-b"
    );
    ack(&runtime, &mut client, "grpc-lite-iso-topic-b", &message_b);

    // Wildcard enumerates only this bind topic's %LMQ%$<parent>$* queues.
    assert_eq!(
        sync(&runtime, &mut client, "grpc-lite-iso-topic-b", vec!["*".into()])
            .status
            .as_ref()
            .unwrap()
            .code,
        Code::Ok as i32
    );
    let response = runtime
        .block_on(client.send_message(send_lite(
            "grpc-lite-iso-topic-b",
            "iso-b-x",
            "lite-x",
            b"b-x",
        )))
        .expect("send lite x")
        .into_inner();
    assert_eq!(
        response.status.as_ref().unwrap().code,
        Code::Ok as i32
    );
    let message_x = receive_one(&runtime, &mut client, "grpc-lite-iso-topic-b");
    assert_eq!(message_x.body, b"b-x");
    assert_eq!(
        message_x
            .system_properties
            .as_ref()
            .unwrap()
            .lite_topic
            .as_deref(),
        Some("lite-x")
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn grpc_lite_offset_option_resets_lite_offset() {
    let dir = temp_dir("grpc-lite-offset-option");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, remoting, grpc) =
        spawn_broker_retry(&dir, &[("MQ_GRPC_LONG_POLL_MS", "200")]);
    create_topic_with_attributes(remoting, "grpc-lite-offset-topic", "+message.type=LITE");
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
    let group = "grpc-lite-offset-group";
    let topic = "grpc-lite-offset-topic";
    let resource = |name: &str| Resource {
        resource_namespace: String::new(),
        name: name.into(),
    };
    let with_client_id = |payload| {
        let mut request = tonic::Request::new(payload);
        request
            .metadata_mut()
            .insert("x-mq-client-id", "lite-offset-client".parse().unwrap());
        request
    };
    register_settings(
        &runtime,
        &mut client,
        "lite-offset-client",
        ClientType::LiteSimpleConsumer as i32,
    );
    let heartbeat = runtime
        .block_on(client.heartbeat(with_client_id(HeartbeatRequest {
            group: Some(resource(group)),
            client_type: ClientType::LiteSimpleConsumer as i32,
        })))
        .expect("heartbeat")
        .into_inner();
    assert_eq!(heartbeat.status.as_ref().unwrap().code, Code::Ok as i32);

    let send_lite = |id: &str, body: &[u8]| SendMessageRequest {
        messages: vec![Message {
            topic: Some(resource(topic)),
            body: body.to_vec(),
            system_properties: Some(SystemProperties {
                message_id: id.into(),
                lite_topic: Some("lite-a".into()),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    for (id, body) in [
        ("off-0", b"off-0".as_slice()),
        ("off-1", b"off-1".as_slice()),
        ("off-2", b"off-2".as_slice()),
    ] {
        let response = runtime
            .block_on(client.send_message(send_lite(id, body)))
            .expect("send lite")
            .into_inner();
        assert_eq!(
            response.status.as_ref().unwrap().code,
            Code::Ok as i32
        );
    }

    let sync = |runtime: &tokio::runtime::Runtime,
                client: &mut MessagingServiceClient<tonic::transport::Channel>,
                offset_option: mq_broker::grpc::messaging::OffsetOption| {
        let request = SyncLiteSubscriptionRequest {
            action: mq_broker::grpc::messaging::LiteSubscriptionAction::PartialAdd as i32,
            topic: Some(resource(topic)),
            group: Some(resource(group)),
            lite_topic_set: vec!["lite-a".into()],
            version: Some(1),
            offset_option: Some(offset_option),
        };
        runtime
            .block_on(client.sync_lite_subscription(request))
            .expect("sync lite")
            .into_inner()
    };
    use mq_broker::grpc::messaging::offset_option::{OffsetType, Policy};
    let synced = sync(
        &runtime,
        &mut client,
        mq_broker::grpc::messaging::OffsetOption {
            offset_type: Some(OffsetType::Offset(1)),
        },
    );
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);

    let receive = |runtime: &tokio::runtime::Runtime,
                   client: &mut MessagingServiceClient<tonic::transport::Channel>| {
        let deadline = Instant::now() + Duration::from_secs(6);
        loop {
            let mut request = tonic::Request::new(ReceiveMessageRequest {
                long_polling_timeout: None,
                attempt_id: String::new(),
                group: Some(resource(group)),
                message_queue: Some(MessageQueue {
                    topic: Some(resource(topic)),
                    id: 0,
                    ..Default::default()
                }),
                filter_expression: None,
                batch_size: 1,
                invisible_duration: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                auto_renew: false,
            });
            request
                .metadata_mut()
                .insert("x-mq-client-id", "lite-offset-client".parse().unwrap());
            let mut stream = runtime
                .block_on(client.receive_message(request))
                .expect("receive")
                .into_inner();
            let mut found = None;
            while let Some(frame) = runtime.block_on(stream.message()).expect("stream") {
                if let Some(Content::Message(message)) = frame.content {
                    found = Some(message);
                }
            }
            if let Some(message) = found {
                return message;
            }
            assert!(
                Instant::now() < deadline,
                "lite message with offset option not delivered"
            );
        }
    };
    let first = receive(&runtime, &mut client);
    assert_eq!(first.body, b"off-1");
    let properties = first.system_properties.as_ref().unwrap();
    let ack = runtime
        .block_on(client.ack_message(AckMessageRequest {
            group: Some(resource(group)),
            topic: Some(resource(topic)),
            entries: vec![AckMessageEntry {
                message_id: properties.message_id.clone(),
                receipt_handle: properties.receipt_handle.clone().unwrap_or_default(),
                lite_topic: Some("lite-a".into()),
            }],
        }))
        .expect("ack")
        .into_inner();
    assert_eq!(ack.status.as_ref().unwrap().code, Code::Ok as i32);

    let synced = sync(
        &runtime,
        &mut client,
        mq_broker::grpc::messaging::OffsetOption {
            offset_type: Some(OffsetType::Policy(Policy::Min as i32)),
        },
    );
    assert_eq!(synced.status.as_ref().unwrap().code, Code::Ok as i32);
    let second = receive(&runtime, &mut client);
    assert_eq!(second.body, b"off-0");

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_send_message_requires_client_id_metadata() {
    let dir = temp_dir("grpc-client-id-required");
    std::fs::create_dir_all(&dir).unwrap();
    let (mut child, _remoting, grpc) = spawn_broker_retry(
        &dir,
        &[("MQ_GRPC_LEGACY_ALLOW_MISSING_CLIENT_ID", "0")],
    );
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
    let request = SendMessageRequest {
        messages: vec![Message {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "client-id-required-topic".into(),
            }),
            body: b"client-id-required".to_vec(),
            system_properties: Some(SystemProperties {
                message_id: "client-id-required-1".into(),
                ..Default::default()
            }),
            ..Default::default()
        }],
    };
    let response = runtime
        .block_on(client.send_message(request))
        .expect("SendMessageResponse")
        .into_inner();
    let status = response.status.expect("status");
    assert_eq!(status.code, 40017);
    assert_eq!(status.message, "client id cannot be empty");
    assert!(response.entries.is_empty());

    let route = runtime
        .block_on(client.query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "client-id-required-topic".into(),
            }),
            endpoints: None,
        }))
        .expect("QueryRouteResponse")
        .into_inner();
    assert_eq!(route.status.expect("route status").code, 40017);
    assert!(route.message_queues.is_empty());

    let assignment = runtime
        .block_on(client.query_assignment(QueryAssignmentRequest {
            topic: Some(Resource {
                resource_namespace: String::new(),
                name: "client-id-required-topic".into(),
            }),
            group: Some(Resource {
                resource_namespace: String::new(),
                name: "client-id-required-group".into(),
            }),
            endpoints: None,
        }))
        .expect("QueryAssignmentResponse")
        .into_inner();
    assert_eq!(assignment.status.expect("assignment status").code, 40017);
    assert!(assignment.assignments.is_empty());

    let ack = runtime
        .block_on(client.ack_message(AckMessageRequest::default()))
        .expect("AckMessageResponse")
        .into_inner();
    assert_eq!(ack.status.expect("ack status").code, 40017);

    let heartbeat = runtime
        .block_on(client.heartbeat(HeartbeatRequest::default()))
        .expect("HeartbeatResponse")
        .into_inner();
    assert_eq!(heartbeat.status.expect("heartbeat status").code, 40017);

    let mut receive_stream = runtime
        .block_on(client.receive_message(ReceiveMessageRequest::default()))
        .expect("ReceiveMessageResponse stream")
        .into_inner();
    let receive_frame = runtime
        .block_on(receive_stream.message())
        .expect("receive frame response")
        .expect("receive frame");
    match receive_frame.content {
        Some(mq_broker::grpc::messaging::receive_message_response::Content::Status(status)) => {
            assert_eq!(status.code, 40017);
        }
        other => panic!("expected receive client-id status, got {other:?}"),
    }

    let mut pull_stream = runtime
        .block_on(client.pull_message(PullMessageRequest::default()))
        .expect("PullMessageResponse stream")
        .into_inner();
    let pull_frame = runtime
        .block_on(pull_stream.message())
        .expect("pull frame response")
        .expect("pull frame");
    match pull_frame.content {
        Some(mq_broker::grpc::messaging::pull_message_response::Content::Status(status)) => {
            assert_eq!(status.code, 40017);
        }
        other => panic!("expected pull client-id status, got {other:?}"),
    }

    let mut telemetry_stream = runtime
        .block_on(client.telemetry(tonic::Request::new(tokio_stream::iter(vec![
            TelemetryCommand::default(),
        ]))))
        .expect("Telemetry stream")
        .into_inner();
    let telemetry_frame = runtime
        .block_on(telemetry_stream.message())
        .expect("telemetry frame response")
        .expect("telemetry frame");
    assert_eq!(telemetry_frame.status.expect("telemetry status").code, 40017);

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
