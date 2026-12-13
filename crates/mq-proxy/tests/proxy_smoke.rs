#![allow(clippy::all)]

//! End-to-end smoke: start the `mq-proxy` binary and query its local route table.
//!
//! The upstream broker endpoint intentionally points at a closed port: QueryRoute
//! is answered locally and the proxy connects lazily, so this verifies startup,
//! the gRPC server and the route shape without needing a broker.

use std::process::{Child, Command};
use std::time::Duration;

use tonic::transport::Channel;

mod pb {
    tonic::include_proto!("apache.rocketmq.v2");
}

use pb::admin_client::AdminClient;
use pb::messaging_service_client::MessagingServiceClient;
use pb::{
    ChangeLogLevelRequest, DescribeSubscriptionRequest, DescribeTopicStatusRequest,
    GetProxyRuntimeStatsRequest, GetTopicRouteRequest, ListConsumerConnectionRequest,
    ListSubscriptionRequest, PrintThreadStackTraceRequest, QueryRouteRequest, Resource,
};

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn query_route_through_proxy_binary() {
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_mqproxy"))
        .args([
            "--grpc-listen",
            &format!("127.0.0.1:{port}"),
            "--broker-grpc",
            "http://127.0.0.1:1",
            "--broker-name",
            "proxy-test",
            "--queues",
            "3",
        ])
        .spawn()
        .expect("spawn mqproxy");
    let _guard = KillOnDrop(child);

    let endpoint = format!("http://127.0.0.1:{port}");
    let mut channel = None;
    for _ in 0..80 {
        if let Ok(c) = Channel::from_shared(endpoint.clone())
            .expect("endpoint")
            .connect()
            .await
        {
            channel = Some(c);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let channel = channel.expect("proxy should accept connections");
    let mut admin = AdminClient::new(channel.clone());
    let stats = admin
        .get_proxy_runtime_stats(GetProxyRuntimeStatsRequest {})
        .await
        .expect("proxy runtime stats")
        .into_inner();
    assert_eq!(
        stats.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(stats.version, env!("CARGO_PKG_VERSION"));
    let route = admin
        .get_topic_route(GetTopicRouteRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "AdminRouteTopic".into(),
            }),
            ..Default::default()
        })
        .await
        .expect("admin topic route")
        .into_inner();
    assert_eq!(
        route.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    assert!(route.topic_route_data.contains("proxy-test"));
    assert!(route.topic_route_data.contains("AdminRouteTopic"));

    let status = admin
        .describe_topic_status(DescribeTopicStatusRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "AdminRouteTopic".into(),
            }),
            ..Default::default()
        })
        .await
        .expect("describe topic")
        .into_inner();
    assert_eq!(
        status.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(status.topic_message_type, pb::MessageType::Normal as i32);

    let group = Resource {
        resource_namespace: "".into(),
        name: "AdminGroup".into(),
    };
    let consumers = admin
        .list_consumer_connection(ListConsumerConnectionRequest {
            group: Some(group.clone()),
            ..Default::default()
        })
        .await
        .expect("consumer connections")
        .into_inner();
    assert_eq!(
        consumers.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    let subscriptions = admin
        .list_subscription(ListSubscriptionRequest {
            group: Some(group.clone()),
            ..Default::default()
        })
        .await
        .expect("subscriptions")
        .into_inner();
    assert_eq!(
        subscriptions.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    let described = admin
        .describe_subscription(DescribeSubscriptionRequest {
            group: Some(group),
            ..Default::default()
        })
        .await
        .expect("describe subscription")
        .into_inner();
    assert_eq!(
        described.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    let trace = admin
        .print_thread_stack_trace(PrintThreadStackTraceRequest {
            ..Default::default()
        })
        .await
        .expect("thread trace")
        .into_inner();
    assert_eq!(
        trace.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    assert!(trace
        .thread_stack_trace
        .as_deref()
        .unwrap_or_default()
        .contains("mqproxy"));
    let changed = admin
        .change_log_level(ChangeLogLevelRequest { level: 2 })
        .await
        .expect("change log level")
        .into_inner();
    assert!(changed.remark.contains("info"));
    let mut client = MessagingServiceClient::new(channel);
    let response = client
        .query_route(QueryRouteRequest {
            topic: Some(Resource {
                resource_namespace: "".into(),
                name: "ProxyTestTopic".into(),
            }),
            endpoints: None,
        })
        .await
        .expect("query route")
        .into_inner();
    assert_eq!(
        response.status.as_ref().map(|s| s.code),
        Some(pb::Code::Ok as i32)
    );
    assert_eq!(response.message_queues.len(), 3);
    let broker = response.message_queues[0]
        .broker
        .as_ref()
        .expect("broker in queue");
    assert_eq!(broker.name, "proxy-test");
    assert_eq!(broker.endpoints.as_ref().unwrap().addresses[0].port, 1);
}
