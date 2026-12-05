//! End-to-end test: broker gRPC <- mq-proxy <- client.

use std::net::TcpListener;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use mq_broker::grpc;
use mq_broker::grpc::proto::{PullMessageRequest, SendMessageRequest};
use mq_broker::metrics::Metrics;
use mq_broker::store::BrokerStore;
use tokio::process::Command;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn wait_channel(url: &str) -> Channel {
    for _ in 0..100 {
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

async fn unary<Req, Resp>(channel: Channel, path: &'static str, request: Req) -> Resp
where
    Req: prost::Message + 'static,
    Resp: prost::Message + Default + 'static,
{
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let codec = tonic::codec::ProstCodec::default();
    client
        .unary(
            Request::new(request),
            PathAndQuery::from_static(path),
            codec,
        )
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_forwards_send_and_pull() {
    let broker_port = free_port();
    let proxy_port = free_port();
    let broker_addr = format!("127.0.0.1:{broker_port}");
    let broker_url = format!("http://{broker_addr}");
    let proxy_url = format!("http://127.0.0.1:{proxy_port}");

    let broker_addr: std::net::SocketAddr = broker_addr.parse().unwrap();
    let store = Arc::new(BrokerStore::new(4));
    let metrics = Arc::new(Metrics::default());
    tokio::spawn(async move {
        let _ = grpc::serve(
            broker_addr,
            store,
            metrics,
            None,
            Arc::new("127.0.0.1:0".to_string()),
            None,
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(Vec::new()),
        )
        .await;
    });

    let broker_channel = wait_channel(&broker_url).await;
    let _: mq_broker::grpc::proto::HealthResponse = unary(
        broker_channel,
        "/mqrust.admin.v1.Admin/Health",
        mq_broker::grpc::proto::HealthRequest {},
    )
    .await;

    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-proxy"))
        .args([
            "--listen",
            &format!("127.0.0.1:{proxy_port}"),
            "--broker",
            &broker_url,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let proxy_channel = wait_channel(&proxy_url).await;
    let sent: mq_broker::grpc::proto::SendMessageResponse = unary(
        proxy_channel.clone(),
        "/mqrust.admin.v1.Admin/SendMessage",
        SendMessageRequest {
            topic: "proxy-e2e".into(),
            body: b"hello-proxy".to_vec(),
            keys: "K1".into(),
            queue_id: 0,
        },
    )
    .await;
    assert!(!sent.msg_id.is_empty());

    let pulled: mq_broker::grpc::proto::PullMessageResponse = unary(
        proxy_channel,
        "/mqrust.admin.v1.Admin/PullMessage",
        PullMessageRequest {
            topic: "proxy-e2e".into(),
            queue_id: 0,
            offset: 0,
            max: 10,
        },
    )
    .await;
    assert_eq!(pulled.messages.len(), 1);
    assert_eq!(pulled.messages[0].msg_id, sent.msg_id);
    assert_eq!(pulled.messages[0].topic, "proxy-e2e");

    let _ = child.kill().await;
}
