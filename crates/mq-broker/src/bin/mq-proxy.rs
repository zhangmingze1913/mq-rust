//! Minimal gRPC proxy: forwards the `mqrust.admin.v1.Admin` surface to a
//! broker. This is a proxy process for our custom proto, not RocketMQ 5.x
//! `apache.rocketmq.v2`.

use clap::Parser;
use mq_broker::grpc::proto;
use proto::admin_server::{Admin, AdminServer};
use proto::{
    HealthRequest, HealthResponse, IndexQueryRequest, IndexQueryResponse, PullMessageRequest,
    PullMessageResponse, SendMessageRequest, SendMessageResponse, StatsRequest, StatsResponse,
    TxStatusRequest, TxStatusResponse,
};
use std::net::SocketAddr;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

#[derive(Parser, Debug)]
#[command(name = "mq-proxy")]
struct Args {
    #[arg(long, default_value = "0.0.0.0:9092")]
    listen: SocketAddr,
    #[arg(long, default_value = "http://127.0.0.1:9091")]
    broker: String,
}

struct Proxy {
    channel: Channel,
}

impl Proxy {
    #[allow(clippy::result_large_err)]
    async fn forward<Req, Resp>(
        &self,
        path: &'static str,
        request: Request<Req>,
    ) -> Result<Response<Resp>, Status>
    where
        Req: prost::Message + 'static,
        Resp: prost::Message + Default + 'static,
    {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone());
        grpc.ready()
            .await
            .map_err(|err| Status::unavailable(format!("broker channel not ready: {err}")))?;
        let codec = tonic::codec::ProstCodec::default();
        grpc.unary(request, PathAndQuery::from_static(path), codec)
            .await
    }
}

#[tonic::async_trait]
impl Admin for Proxy {
    async fn health(
        &self,
        request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/Health", request).await
    }

    async fn stats(
        &self,
        request: Request<StatsRequest>,
    ) -> Result<Response<StatsResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/Stats", request).await
    }

    async fn tx_status(
        &self,
        request: Request<TxStatusRequest>,
    ) -> Result<Response<TxStatusResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/TxStatus", request)
            .await
    }

    async fn index_query(
        &self,
        request: Request<IndexQueryRequest>,
    ) -> Result<Response<IndexQueryResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/IndexQuery", request)
            .await
    }

    async fn send_message(
        &self,
        request: Request<SendMessageRequest>,
    ) -> Result<Response<SendMessageResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/SendMessage", request)
            .await
    }

    async fn pull_message(
        &self,
        request: Request<PullMessageRequest>,
    ) -> Result<Response<PullMessageResponse>, Status> {
        self.forward("/mqrust.admin.v1.Admin/PullMessage", request)
            .await
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();
    let channel = Endpoint::from_shared(args.broker)?.connect().await?;
    let proxy = Proxy { channel };
    tracing::info!(listen = %args.listen, "mq-proxy listening");
    tonic::transport::Server::builder()
        .add_service(AdminServer::new(proxy))
        .serve(args.listen)
        .await?;
    Ok(())
}
