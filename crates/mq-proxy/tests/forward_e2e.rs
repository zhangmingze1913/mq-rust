#![allow(clippy::all)]
//! End-to-end: 5.x gRPC client -> mqproxy -> real broker gRPC service.
//!
//! Covers QueryRoute, SendMessage forwarding, ReceiveMessage streaming (which
//! allocates an invisible lease and returns a receipt handle), and AckMessage
//! forwarding. The broker runs in-process with an empty store; mqproxy is the
//! binary under test.

use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use mq_broker::metrics::Metrics;
use mq_broker::store::BrokerStore;
use tokio::process::Command;
use tonic::transport::{Channel, Endpoint};

mod pb {
    tonic::include_proto!("apache.rocketmq.v2");
}

use pb::admin_client::AdminClient;
use pb::list_message_request::SearchKey;
use pb::messaging_service_client::MessagingServiceClient;
use pb::receive_message_response::Content;
use pb::{
    AckMessageEntry, AckMessageRequest, AdminSendMessageRequest, DeleteSubscriptionRequest,
    DescribeGroupAccumulationRequest, FilterExpression, FilterType, GetConsumerRunningInfoRequest,
    ListMessageRequest, Message, QueryRouteRequest, QueryTimeSpanRequest, ReceiveMessageRequest,
    ResetGroupOffsetRequest, Resource, SendMessageRequest, SystemProperties, VerifyMessageRequest,
};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn wait_channel(url: &str) -> Channel {
    for _ in 0..120 {
        if let Ok(channel) = Endpoint::from_shared(url.to_string())
            .unwrap()
            .connect()
            .await
        {
            return channel;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("channel not ready: {url}");
}

fn now_timestamp() -> prost_types::Timestamp {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    prost_types::Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

fn test_message(topic: &str) -> Message {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    Message {
        topic: Some(Resource {
            resource_namespace: "".into(),
            name: topic.into(),
        }),
        user_properties: HashMap::new(),
        system_properties: Some(SystemProperties {
            tag: Some("tagA".into()),
            keys: Vec::new(),
            message_id: format!("proxy-msg-{id}"),
            body_digest: None,
            body_encoding: 0,
            message_type: 0,
            born_timestamp: Some(now_timestamp()),
            born_host: "127.0.0.1".into(),
            store_timestamp: None,
            store_host: String::new(),
            delivery_timestamp: None,
            receipt_handle: None,
            queue_id: 0,
            queue_offset: None,
            invisible_duration: None,
            delivery_attempt: None,
            message_group: None,
            trace_context: None,
            orphaned_transaction_recovery_duration: None,
            dead_letter_queue: None,
            lite_topic: None,
            priority: None,
        }),
        body: b"proxy-pop-body".to_vec(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_forwards_send_receive_ack() {
    let broker_port = free_port();
    let proxy_port = free_port();
    let admin_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        loop {
            let Ok((mut stream, _)) = admin_listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            let mut request = String::new();
            loop {
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                request.push_str(&String::from_utf8_lossy(&buf[..n]));
                if request.contains("\r\n\r\n") {
                    break;
                }
            }
            let body = if request.starts_with("GET /messages/query") {
                r#"{"count":1,"messages":[{"msg_id":"Q1","topic":"ProxyPopTopic","queue_id":0,"queue_offset":1,"body":"admin-body"}]}"#.to_string()
            } else if request.starts_with("POST /groups/reset-offset-by-time") {
                r#"{"offsets":{"0":0}}"#.to_string()
            } else if request.starts_with("GET /messages/verify") {
                r#"{"found":true,"topic":"ProxyPopTopic","msg_id":"Q1"}"#.to_string()
            } else if request.starts_with("GET /groups/subscriptions") {
                r#"{"group":"proxy-e2e-group","subscriptions":[{"topic":"ProxyPopTopic","sub_string":"*","expression_type":"TAG"}]}"#.to_string()
            } else if request.starts_with("GET /groups/accumulation") {
                r#"{"group":"proxy-e2e-group","topics":{"ProxyPopTopic":{"ready_messages":3,"inflight_messages":0,"accumulation":3}}}"#.to_string()
            } else if request.starts_with("GET /topics/time-span") {
                r#"{"topic":"ProxyPopTopic","spans":[{"queue":0,"min_timestamp":1,"max_timestamp":2}]}"#.to_string()
            } else if request.starts_with("POST /groups/delete-subscription") {
                r#"{"removed":true}"#.to_string()
            } else {
                r#"{"error":"not found"}"#.to_string()
            };
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.shutdown(std::net::Shutdown::Write);
        }
    });
    let broker_addr: std::net::SocketAddr = format!("127.0.0.1:{broker_port}").parse().unwrap();
    let broker_url = format!("http://127.0.0.1:{broker_port}");
    let proxy_url = format!("http://127.0.0.1:{proxy_port}");

    let store = Arc::new(BrokerStore::new(4));
    let metrics = Arc::new(Metrics::default());
    let advertise = Arc::new(format!("127.0.0.1:{broker_port}"));
    tokio::spawn(async move {
        let _ = mq_broker::grpc::serve(
            broker_addr,
            store,
            metrics,
            None,
            advertise,
            None,
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(Vec::new()),
        )
        .await;
    });

    let _ = wait_channel(&broker_url).await;
    let child = Command::new(env!("CARGO_BIN_EXE_mqproxy"))
        .args([
            "--grpc-listen",
            &format!("127.0.0.1:{proxy_port}"),
            "--broker-grpc",
            &broker_url,
            "--broker-name",
            "proxy-e2e",
            "--queues",
            "2",
            "--broker-admin",
            &format!("http://127.0.0.1:{admin_port}"),
        ])
        .kill_on_drop(true)
        .spawn()
        .expect("spawn mqproxy");
    let _guard = child;

    let proxy_channel = wait_channel(&proxy_url).await;
    let mut admin = AdminClient::new(proxy_channel.clone());
    let mut client = MessagingServiceClient::new(proxy_channel);

    let route = client
        .query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            endpoints: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(route.message_queues.len(), 2);

    let sent = client
        .send_message(SendMessageRequest {
            messages: vec![test_message("ProxyPopTopic")],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(sent.status.unwrap().code, pb::Code::Ok as i32);
    assert!(!sent.entries[0].message_id.is_empty());

    let queue = route.message_queues[0].clone();
    let mut stream = client
        .receive_message(ReceiveMessageRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            message_queue: Some(queue),
            filter_expression: Some(FilterExpression {
                r#type: FilterType::Tag as i32,
                expression: "*".into(),
            }),
            batch_size: 1,
            invisible_duration: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            auto_renew: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut delivered = None;
    while let Some(frame) = stream.message().await.expect("receive frame") {
        if let Some(Content::Message(message)) = frame.content {
            delivered = Some(message);
            break;
        }
    }
    let message = delivered.expect("delivered message");
    let system = message.system_properties.expect("system properties");
    let receipt = system.receipt_handle.expect("receipt handle");

    let ack = client
        .ack_message(AckMessageRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            entries: vec![AckMessageEntry {
                message_id: system.message_id.clone(),
                receipt_handle: receipt,
                lite_topic: None,
            }],
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack.status.unwrap().code, pb::Code::Ok as i32);

    let admin_sent = admin
        .admin_send_message(AdminSendMessageRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            tag: Some("admin".into()),
            key: Some("admin-key".into()),
            body: b"admin-body".to_vec(),
            ..Default::default()
        })
        .await
        .expect("admin send")
        .into_inner();
    assert_eq!(
        admin_sent.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
    assert!(!admin_sent.message_id.is_empty());

    let queried = admin
        .query_message(ListMessageRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            max_message_nums: 1,
            search_key: Some(SearchKey::MessageKey("admin-key".into())),
            ..Default::default()
        })
        .await
        .expect("query message")
        .into_inner();
    assert_eq!(
        queried.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(queried.messages.len(), 1);
    assert_eq!(queried.messages[0].body, b"admin-body");

    let deleted = admin
        .delete_subscription(DeleteSubscriptionRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            ..Default::default()
        })
        .await
        .expect("delete subscription")
        .into_inner();
    assert_eq!(
        deleted.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );

    let reset = admin
        .reset_group_offset(ResetGroupOffsetRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            reset_timestamp: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 0,
            }),
            ..Default::default()
        })
        .await
        .expect("reset offset")
        .into_inner();
    assert_eq!(
        reset.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );

    let span = admin
        .query_time_span(QueryTimeSpanRequest {
            topics: vec![Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }],
            ..Default::default()
        })
        .await
        .expect("query time span")
        .into_inner();
    assert_eq!(
        span.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(span.queue_time_span_list.len(), 1);
    assert_eq!(span.queue_time_span_list[0].min_timestamp, 1);
    assert_eq!(span.queue_time_span_list[0].max_timestamp, 2);

    let accumulation = admin
        .describe_group_accumulation(DescribeGroupAccumulationRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            topics: vec![Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }],
            ..Default::default()
        })
        .await
        .expect("group accumulation")
        .into_inner();
    assert_eq!(
        accumulation.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(accumulation.accumulation.unwrap().accumulation, 3);

    let running = admin
        .get_consumer_running_info(GetConsumerRunningInfoRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            client_id: "client-1".into(),
            ..Default::default()
        })
        .await
        .expect("consumer running info")
        .into_inner();
    assert_eq!(
        running.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
    let info = running.consumer_running_info.unwrap();
    assert_eq!(
        info.properties.get("group").map(String::as_str),
        Some("proxy-e2e-group")
    );
    assert!(info.subscriptions.contains_key("ProxyPopTopic"));

    let verified = admin
        .verify_message(VerifyMessageRequest {
            group: Some(Resource {
                resource_namespace: "".into(),
                name: "proxy-e2e-group".into(),
            }),
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyPopTopic".into(),
            }),
            message_id: "Q1".into(),
            ..Default::default()
        })
        .await
        .expect("verify message")
        .into_inner();
    assert_eq!(
        verified.status.as_ref().map(|status| status.code),
        Some(pb::Code::Ok as i32)
    );
}
