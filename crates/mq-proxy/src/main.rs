//! mq-proxy: RocketMQ 5.x proxy scaffolding.
//! mq-proxy：RocketMQ 5.x Proxy 骨架。
//!
//! Phase 1 of the 2.x plan (docs/63): terminate the 5.x gRPC MessagingService on a
//! standalone process and forward data-plane calls to a broker's gRPC endpoint.
//! `QueryRoute` is answered locally so a 5.x client can discover the broker;
//! unary calls are delegated to the upstream broker. Streaming receive/pull and
//! telemetry are explicit UNIMPLEMENTED until the next phase.
//! 2.x 计划的 Phase 1（见 docs/63）：独立进程承接 5.x gRPC MessagingService，把数据面
//! 调用转发到 broker 的 gRPC 端点；`QueryRoute` 本地应答以便客户端发现 broker；
//! 一元调用委托给上游 broker；流式 receive/pull 与 telemetry 暂返回 UNIMPLEMENTED。

#![allow(clippy::result_large_err)]

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use clap::Parser;
use tonic::codegen::tokio_stream::Stream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};

pub mod pb {
    #![allow(clippy::all)]
    tonic::include_proto!("apache.rocketmq.v2");
}

use pb::messaging_service_client::MessagingServiceClient;
use pb::messaging_service_server::{MessagingService, MessagingServiceServer};
use pb::Code;
use pb::{
    AckMessageRequest, AckMessageResponse, Address, AddressScheme, Broker,
    ChangeInvisibleDurationRequest, ChangeInvisibleDurationResponse, EndTransactionRequest,
    EndTransactionResponse, Endpoints, ForwardMessageToDeadLetterQueueRequest,
    ForwardMessageToDeadLetterQueueResponse, GetOffsetRequest, GetOffsetResponse, HeartbeatRequest,
    HeartbeatResponse, MessageQueue, NotifyClientTerminationRequest,
    NotifyClientTerminationResponse, Permission, PullMessageRequest, PullMessageResponse,
    QueryAssignmentRequest, QueryAssignmentResponse, QueryOffsetRequest, QueryOffsetResponse,
    QueryRouteRequest, QueryRouteResponse, RecallMessageRequest, RecallMessageResponse,
    ReceiveMessageRequest, ReceiveMessageResponse, SendMessageRequest, SendMessageResponse,
    Status as RmqStatus, SyncLiteSubscriptionRequest, SyncLiteSubscriptionResponse,
    TelemetryCommand, UpdateOffsetRequest, UpdateOffsetResponse,
};

type Client = Arc<MessagingServiceClient<Channel>>;
type StreamOf<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// CLI options for the proxy process.
/// Proxy 进程的命令行参数。
#[derive(Debug, Parser)]
#[command(
    name = "mq-proxy",
    version,
    about = "RocketMQ 5.x gRPC proxy (2.x scaffolding)"
)]
struct Args {
    /// gRPC listen address for 5.x clients.
    /// 面向 5.x 客户端的 gRPC 监听地址。
    #[arg(long, default_value = "0.0.0.0:8080")]
    grpc_listen: SocketAddr,

    /// Upstream broker gRPC endpoint, e.g. http://127.0.0.1:8081.
    /// 上游 broker 的 gRPC 地址，例如 http://127.0.0.1:8081。
    #[arg(long, default_value = "http://127.0.0.1:8081")]
    broker_grpc: String,

    /// Broker name exposed in QueryRoute responses.
    /// QueryRoute 响应中的 broker 名称。
    #[arg(long, default_value = "mq-broker")]
    broker_name: String,

    /// Number of queues advertised per topic (Phase 1 static route).
    /// 每个 topic 对外暴露的队列数（Phase 1 静态路由）。
    #[arg(long, default_value_t = 4)]
    queues: i32,
}

/// Stateless proxy handler delegating to one upstream broker.
/// 无状态代理处理器，委托给单个上游 broker。
#[derive(Clone)]
struct Proxy {
    client: Client,
    broker_name: String,
    broker_host: String,
    broker_port: i32,
    queues: i32,
}

impl Proxy {
    fn ok() -> RmqStatus {
        RmqStatus {
            code: Code::Ok as i32,
            message: String::new(),
        }
    }

    fn broker(&self) -> Broker {
        Broker {
            name: self.broker_name.clone(),
            id: 0,
            endpoints: Some(Endpoints {
                scheme: AddressScheme::DomainName as i32,
                addresses: vec![Address {
                    host: self.broker_host.clone(),
                    port: self.broker_port,
                }],
            }),
        }
    }
}

type ReceiveMessageStream = StreamOf<ReceiveMessageResponse>;
type PullMessageStream = StreamOf<PullMessageResponse>;
type TelemetryStream = StreamOf<TelemetryCommand>;

#[tonic::async_trait]
impl MessagingService for Proxy {
    type ReceiveMessageStream = ReceiveMessageStream;
    type PullMessageStream = PullMessageStream;
    type TelemetryStream = TelemetryStream;

    async fn send_message(
        &self,
        request: Request<SendMessageRequest>,
    ) -> Result<Response<SendMessageResponse>, Status> {
        let mut client = (*self.client).clone();
        client.send_message(request).await
    }

    async fn receive_message(
        &self,
        request: Request<ReceiveMessageRequest>,
    ) -> Result<Response<Self::ReceiveMessageStream>, Status> {
        let mut client = (*self.client).clone();
        let response = client.receive_message(request).await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn ack_message(
        &self,
        request: Request<AckMessageRequest>,
    ) -> Result<Response<AckMessageResponse>, Status> {
        let mut client = (*self.client).clone();
        client.ack_message(request).await
    }

    async fn query_route(
        &self,
        request: Request<QueryRouteRequest>,
    ) -> Result<Response<QueryRouteResponse>, Status> {
        let topic = request.into_inner().topic;
        let broker = self.broker();
        let queues: Vec<MessageQueue> = (0..self.queues)
            .map(|id| MessageQueue {
                topic: topic.clone(),
                id,
                permission: Permission::ReadWrite as i32,
                broker: Some(broker.clone()),
                accept_message_types: Vec::new(),
            })
            .collect();
        Ok(Response::new(QueryRouteResponse {
            status: Some(Self::ok()),
            message_queues: queues,
        }))
    }

    async fn query_assignment(
        &self,
        request: Request<QueryAssignmentRequest>,
    ) -> Result<Response<QueryAssignmentResponse>, Status> {
        let mut client = (*self.client).clone();
        client.query_assignment(request).await
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let mut client = (*self.client).clone();
        client.heartbeat(request).await
    }

    async fn change_invisible_duration(
        &self,
        request: Request<ChangeInvisibleDurationRequest>,
    ) -> Result<Response<ChangeInvisibleDurationResponse>, Status> {
        let mut client = (*self.client).clone();
        client.change_invisible_duration(request).await
    }

    async fn telemetry(
        &self,
        request: Request<tonic::Streaming<TelemetryCommand>>,
    ) -> Result<Response<Self::TelemetryStream>, Status> {
        // Relay client telemetry frames to the upstream broker through a bounded
        // channel. The upstream response stream is returned unchanged; if either
        // side closes, the relay task ends and the stream completes.
        // 通过有界通道把客户端 telemetry 帧转发到上游 broker，上游响应流原样返回；
        // 任一侧关闭时中继任务结束、流正常完成。
        let mut inbound = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel::<TelemetryCommand>(64);
        tokio::spawn(async move {
            while let Ok(Some(command)) = inbound.message().await {
                if tx.send(command).await.is_err() {
                    break;
                }
            }
        });
        let mut client = (*self.client).clone();
        let response = client
            .telemetry(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn notify_client_termination(
        &self,
        request: Request<NotifyClientTerminationRequest>,
    ) -> Result<Response<NotifyClientTerminationResponse>, Status> {
        let mut client = (*self.client).clone();
        client.notify_client_termination(request).await
    }

    async fn end_transaction(
        &self,
        request: Request<EndTransactionRequest>,
    ) -> Result<Response<EndTransactionResponse>, Status> {
        let mut client = (*self.client).clone();
        client.end_transaction(request).await
    }

    async fn forward_message_to_dead_letter_queue(
        &self,
        request: Request<ForwardMessageToDeadLetterQueueRequest>,
    ) -> Result<Response<ForwardMessageToDeadLetterQueueResponse>, Status> {
        let mut client = (*self.client).clone();
        client.forward_message_to_dead_letter_queue(request).await
    }

    async fn get_offset(
        &self,
        request: Request<GetOffsetRequest>,
    ) -> Result<Response<GetOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.get_offset(request).await
    }

    async fn update_offset(
        &self,
        request: Request<UpdateOffsetRequest>,
    ) -> Result<Response<UpdateOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.update_offset(request).await
    }

    async fn query_offset(
        &self,
        request: Request<QueryOffsetRequest>,
    ) -> Result<Response<QueryOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.query_offset(request).await
    }

    async fn pull_message(
        &self,
        request: Request<PullMessageRequest>,
    ) -> Result<Response<Self::PullMessageStream>, Status> {
        let mut client = (*self.client).clone();
        let response = client.pull_message(request).await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn recall_message(
        &self,
        request: Request<RecallMessageRequest>,
    ) -> Result<Response<RecallMessageResponse>, Status> {
        let mut client = (*self.client).clone();
        client.recall_message(request).await
    }

    async fn sync_lite_subscription(
        &self,
        request: Request<SyncLiteSubscriptionRequest>,
    ) -> Result<Response<SyncLiteSubscriptionResponse>, Status> {
        let mut client = (*self.client).clone();
        client.sync_lite_subscription(request).await
    }
}

fn split_endpoint(raw: &str) -> anyhow::Result<(String, i32)> {
    let without_scheme = raw.split("://").nth(1).unwrap_or(raw);
    let (host, port) = without_scheme
        .rsplit_once(':')
        .ok_or_else(|| anyhow::anyhow!("broker gRPC endpoint must be host:port: {raw}"))?;
    Ok((host.to_string(), port.parse()?))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    let (broker_host, broker_port) = split_endpoint(&args.broker_grpc)?;
    // Lazy connect: the proxy must start even while the upstream broker is
    // restarting; QueryRoute can still answer and writes fail until it is back.
    // 延迟连接：上游 broker 重启期间代理仍可启动并回答 QueryRoute，写入待其恢复。
    let channel = Endpoint::from_shared(args.broker_grpc.clone())?.connect_lazy();
    let client: Client = Arc::new(MessagingServiceClient::new(channel));
    let proxy = Proxy {
        client,
        broker_name: args.broker_name.clone(),
        broker_host,
        broker_port,
        queues: args.queues.max(1),
    };
    tracing::info!(
        listen = %args.grpc_listen,
        broker = %args.broker_grpc,
        "mq-proxy listening (Phase 1 scaffolding)"
    );
    Server::builder()
        .add_service(MessagingServiceServer::new(proxy))
        .serve(args.grpc_listen)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::split_endpoint;

    #[test]
    fn parses_broker_endpoint() {
        assert_eq!(
            split_endpoint("http://127.0.0.1:8081").unwrap(),
            ("127.0.0.1".to_string(), 8081)
        );
        assert_eq!(
            split_endpoint("127.0.0.1:9000").unwrap(),
            ("127.0.0.1".to_string(), 9000)
        );
        assert!(split_endpoint("127.0.0.1").is_err());
    }
}
