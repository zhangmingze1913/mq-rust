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
use std::sync::{Arc, OnceLock};

use clap::Parser;
use tonic::codegen::tokio_stream::Stream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{reload, EnvFilter, Registry};

pub mod pb {
    #![allow(clippy::all)]
    tonic::include_proto!("apache.rocketmq.v2");
}

use pb::admin_server::{Admin, AdminServer};
use pb::messaging_service_client::MessagingServiceClient;
use pb::messaging_service_server::{MessagingService, MessagingServiceServer};
use pb::Code;
use pb::{
    AckMessageRequest, AckMessageResponse, Address, AddressScheme, AdminSendMessageRequest,
    AdminSendMessageResponse, Broker, ChangeInvisibleDurationRequest,
    ChangeInvisibleDurationResponse, ChangeLogLevelRequest, ChangeLogLevelResponse,
    DeleteSubscriptionRequest, DeleteSubscriptionResponse, DescribeGroupAccumulationRequest,
    DescribeGroupAccumulationResponse, DescribeSubscriptionRequest, DescribeSubscriptionResponse,
    DescribeTopicStatusRequest, DescribeTopicStatusResponse, EndTransactionRequest,
    EndTransactionResponse, Endpoints, ForwardMessageToDeadLetterQueueRequest,
    ForwardMessageToDeadLetterQueueResponse, GetConsumerRunningInfoRequest,
    GetConsumerRunningInfoResponse, GetOffsetRequest, GetOffsetResponse,
    GetProxyRuntimeStatsRequest, GetProxyRuntimeStatsResponse, GetTopicRouteRequest,
    GetTopicRouteResponse, HeartbeatRequest, HeartbeatResponse, ListConsumerConnectionRequest,
    ListConsumerConnectionResponse, ListMessageRequest, ListMessageResponse,
    ListSubscriptionRequest, ListSubscriptionResponse, MessageQueue, MessageType,
    NotifyClientTerminationRequest, NotifyClientTerminationResponse, Permission,
    PrintThreadStackTraceRequest, PrintThreadStackTraceResponse, PullMessageRequest,
    PullMessageResponse, QueryAssignmentRequest, QueryAssignmentResponse, QueryOffsetRequest,
    QueryOffsetResponse, QueryRouteRequest, QueryRouteResponse, QueryTimeSpanRequest,
    QueryTimeSpanResponse, RecallMessageRequest, RecallMessageResponse, ReceiveMessageRequest,
    ReceiveMessageResponse, ResetGroupOffsetRequest, ResetGroupOffsetResponse, Resource,
    SendMessageRequest, SendMessageResponse, Status as RmqStatus, SyncLiteSubscriptionRequest,
    SyncLiteSubscriptionResponse, TelemetryCommand, UpdateOffsetRequest, UpdateOffsetResponse,
    VerifyMessageRequest, VerifyMessageResponse,
};

/// Reload handle for ChangeLogLevel; set once in main.
/// ChangeLogLevel 使用的日志级别热更新句柄；main 中初始化一次。
static LOG_RELOAD: OnceLock<reload::Handle<EnvFilter, Registry>> = OnceLock::new();

type Client = Arc<MessagingServiceClient<Channel>>;
type StreamOf<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Generate a non-blank `x-mq-client-id` for internal forwarding when the
/// caller omitted it (5.5.1 proxy always forwards a client id).
fn with_default_client_id<T>(mut request: Request<T>) -> Request<T> {
    let missing = request
        .metadata()
        .get("x-mq-client-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .unwrap_or_default()
        .is_empty();
    if missing {
        request.metadata_mut().insert(
            "x-mq-client-id",
            "mq-rs-proxy".parse().expect("valid ascii metadata"),
        );
    }
    request
}

/// CLI options for the proxy process.
/// Proxy 进程的命令行参数。
#[derive(Debug, Parser)]
#[command(
    name = "mqproxy",
    version,
    about = "RocketMQ 5.x gRPC proxy (2.x scaffolding)"
)]
struct Args {
    /// gRPC listen address for 5.x clients.
    /// 面向 5.x 客户端的 gRPC 监听地址。
    #[arg(long, default_value = "0.0.0.0:8080")]
    grpc_listen: SocketAddr,

    /// Optional broker admin HTTP base for QueryMessage.
    /// 可选 broker admin HTTP 地址，用于 QueryMessage。
    #[arg(long)]
    broker_admin: Option<String>,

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
    broker_admin: Option<String>,
}

impl Proxy {
    async fn admin_get(&self, path: &str) -> Result<serde_json::Value, Status> {
        let Some(base) = self.broker_admin.clone() else {
            return Err(Status::failed_precondition(
                "proxy started without --broker-admin",
            ));
        };
        let path = path.to_string();
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let host = base.trim_start_matches("http://");
            let mut stream = std::net::TcpStream::connect(host)
                .map_err(|err| Status::unavailable(err.to_string()))?;
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .ok();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
            )
            .map_err(|err| Status::internal(err.to_string()))?;
            let mut raw = Vec::new();
            stream
                .read_to_end(&mut raw)
                .map_err(|err| Status::internal(err.to_string()))?;
            let text = String::from_utf8_lossy(&raw);
            let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
            if !head.starts_with("HTTP/1.1 200") {
                return Err(Status::internal(format!(
                    "broker admin returned {}",
                    head.lines().next().unwrap_or("")
                )));
            }
            serde_json::from_str(body).map_err(|err| Status::internal(err.to_string()))
        })
        .await
        .map_err(|err| Status::internal(err.to_string()))?
    }

    async fn admin_post(&self, path: &str) -> Result<serde_json::Value, Status> {
        let Some(base) = self.broker_admin.clone() else {
            return Err(Status::failed_precondition(
                "proxy started without --broker-admin",
            ));
        };
        let path = path.to_string();
        tokio::task::spawn_blocking(move || {
            use std::io::{Read, Write};
            let host = base.trim_start_matches("http://");
            let mut stream = std::net::TcpStream::connect(host)
                .map_err(|err| Status::unavailable(err.to_string()))?;
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .ok();
            write!(
                stream,
                "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .map_err(|err| Status::internal(err.to_string()))?;
            let mut raw = Vec::new();
            stream
                .read_to_end(&mut raw)
                .map_err(|err| Status::internal(err.to_string()))?;
            let text = String::from_utf8_lossy(&raw);
            let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
            if !head.starts_with("HTTP/1.1 200") {
                return Err(Status::internal(format!(
                    "broker admin returned {}",
                    head.lines().next().unwrap_or("")
                )));
            }
            serde_json::from_str(body).map_err(|err| Status::internal(err.to_string()))
        })
        .await
        .map_err(|err| Status::internal(err.to_string()))?
    }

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
impl Admin for Proxy {
    async fn get_proxy_runtime_stats(
        &self,
        _request: Request<GetProxyRuntimeStatsRequest>,
    ) -> Result<Response<GetProxyRuntimeStatsResponse>, Status> {
        Ok(Response::new(GetProxyRuntimeStatsResponse {
            status: Some(Self::ok()),
            proxy_name: self.broker_name.clone(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            in_tps: 0.0,
            out_tps: 0.0,
            connections: 0,
            producers: 0,
            consumers: 0,
        }))
    }

    async fn admin_send_message(
        &self,
        request: Request<AdminSendMessageRequest>,
    ) -> Result<Response<AdminSendMessageResponse>, Status> {
        let request = request.into_inner();
        let message_id = request
            .system_properties
            .as_ref()
            .map(|system| system.message_id.clone())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "admin-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|duration| duration.as_nanos())
                        .unwrap_or(0)
                )
            });
        let message = pb::Message {
            topic: request.topic,
            user_properties: request.user_properties,
            system_properties: Some(pb::SystemProperties {
                tag: request.tag,
                keys: request.key.into_iter().collect(),
                message_id,
                message_type: MessageType::Normal as i32,
                ..Default::default()
            }),
            body: request.body,
        };
        let mut client = (*self.client).clone();
        let mut forwarded = Request::new(SendMessageRequest {
            messages: vec![message],
        });
        forwarded.metadata_mut().insert(
            "x-mq-client-id",
            "mq-rs-proxy-admin".parse().expect("valid ascii metadata"),
        );
        let response = client
            .send_message(forwarded)
            .await?
            .into_inner();
        let entry = response.entries.first();
        Ok(Response::new(AdminSendMessageResponse {
            status: Some(
                entry
                    .and_then(|entry| entry.status.clone())
                    .or(response.status)
                    .unwrap_or_else(Self::ok),
            ),
            message_id: entry
                .map(|entry| entry.message_id.clone())
                .unwrap_or_default(),
        }))
    }

    async fn describe_topic_status(
        &self,
        _request: Request<DescribeTopicStatusRequest>,
    ) -> Result<Response<DescribeTopicStatusResponse>, Status> {
        Ok(Response::new(DescribeTopicStatusResponse {
            status: Some(Self::ok()),
            topic_message_type: MessageType::Normal as i32,
            description: Some("normal".to_string()),
            create_timestamp: None,
            tags: std::collections::HashMap::new(),
        }))
    }

    async fn get_topic_route(
        &self,
        request: Request<GetTopicRouteRequest>,
    ) -> Result<Response<GetTopicRouteResponse>, Status> {
        let topic = request
            .into_inner()
            .topic
            .map(|resource| resource.name)
            .unwrap_or_default();
        let route = format!(
            r#"{{"brokerDatas":[{{"cluster":"default","brokerName":"{}","brokerAddrs":{{"0":"{}:{}"}}}}],"queueDatas":[{{"brokerName":"{}","readQueueNums":{},"writeQueueNums":{},"perm":6,"topicSysFlag":0,"topic":"{}"}}]}}"#,
            self.broker_name,
            self.broker_host,
            self.broker_port,
            self.broker_name,
            self.queues,
            self.queues,
            topic,
        );
        Ok(Response::new(GetTopicRouteResponse {
            status: Some(Self::ok()),
            topic_route_data: route,
        }))
    }

    async fn list_subscription(
        &self,
        _request: Request<ListSubscriptionRequest>,
    ) -> Result<Response<ListSubscriptionResponse>, Status> {
        Ok(Response::new(ListSubscriptionResponse {
            status: Some(Self::ok()),
            subscription_info: Vec::new(),
        }))
    }

    async fn describe_group_accumulation(
        &self,
        request: Request<DescribeGroupAccumulationRequest>,
    ) -> Result<Response<DescribeGroupAccumulationResponse>, Status> {
        let request = request.into_inner();
        let group = request
            .group
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        let topics: Vec<String> = request
            .topics
            .iter()
            .map(|resource| resource.name.clone())
            .collect();
        let body = self
            .admin_get(&format!(
                "/groups/accumulation?group={group}&topics={}",
                topics.join(",")
            ))
            .await?;
        let mut total = 0i64;
        let mut table = std::collections::HashMap::new();
        if let Some(entries) = body["topics"].as_object() {
            for (topic, entry) in entries {
                let ready = entry["ready_messages"].as_i64().unwrap_or(0);
                total += ready;
                table.insert(
                    topic.clone(),
                    pb::describe_group_accumulation_response::GroupAccumulation {
                        inflight_messages: 0,
                        ready_messages: ready,
                        accumulation: ready,
                        deliver_delay_time: None,
                        last_consume_timestamp: 0,
                    },
                );
            }
        }
        Ok(Response::new(DescribeGroupAccumulationResponse {
            status: Some(Self::ok()),
            accumulation: Some(
                pb::describe_group_accumulation_response::GroupAccumulation {
                    inflight_messages: 0,
                    ready_messages: total,
                    accumulation: total,
                    deliver_delay_time: None,
                    last_consume_timestamp: 0,
                },
            ),
            topic_accumulation: table,
            lite_topic_accumulation: std::collections::HashMap::new(),
        }))
    }

    async fn query_message(
        &self,
        request: Request<ListMessageRequest>,
    ) -> Result<Response<ListMessageResponse>, Status> {
        use pb::list_message_request::SearchKey;
        let request = request.into_inner();
        let topic = request
            .topic
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        let Some(SearchKey::MessageKey(key)) = request.search_key else {
            return Err(Status::unimplemented(
                "QueryMessage currently supports message_key only",
            ));
        };
        let max = request.max_message_nums.max(1);
        let body = self
            .admin_get(&format!(
                "/messages/query?topic={topic}&key={key}&max={max}"
            ))
            .await?;
        let messages: Vec<pb::Message> = body["messages"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .map(|item| pb::Message {
                        topic: Some(Resource {
                            resource_namespace: String::new(),
                            name: item["topic"].as_str().unwrap_or(&topic).to_string(),
                        }),
                        user_properties: std::collections::HashMap::new(),
                        system_properties: Some(pb::SystemProperties {
                            message_id: item["msg_id"].as_str().unwrap_or_default().to_string(),
                            queue_id: item["queue_id"].as_i64().unwrap_or(0) as i32,
                            queue_offset: item["queue_offset"].as_i64(),
                            ..Default::default()
                        }),
                        body: item["body"]
                            .as_str()
                            .unwrap_or_default()
                            .as_bytes()
                            .to_vec(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Response::new(ListMessageResponse {
            status: Some(Self::ok()),
            messages,
            scroll_id: String::new(),
        }))
    }

    async fn change_log_level(
        &self,
        request: Request<ChangeLogLevelRequest>,
    ) -> Result<Response<ChangeLogLevelResponse>, Status> {
        let level = match request.into_inner().level {
            0 => "trace",
            1 => "debug",
            2 => "info",
            3 => "warn",
            4 => "error",
            _ => "info",
        };
        let remark = match LOG_RELOAD.get() {
            Some(handle) if handle.reload(EnvFilter::new(level)).is_ok() => {
                format!("log level changed to {level}")
            }
            _ => "log level unchanged".to_string(),
        };
        Ok(Response::new(ChangeLogLevelResponse { remark }))
    }

    async fn list_consumer_connection(
        &self,
        _request: Request<ListConsumerConnectionRequest>,
    ) -> Result<Response<ListConsumerConnectionResponse>, Status> {
        Ok(Response::new(ListConsumerConnectionResponse {
            status: Some(Self::ok()),
            client_info: Vec::new(),
        }))
    }

    async fn get_consumer_running_info(
        &self,
        request: Request<GetConsumerRunningInfoRequest>,
    ) -> Result<Response<GetConsumerRunningInfoResponse>, Status> {
        let request = request.into_inner();
        let group = request
            .group
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        let body = self
            .admin_get(&format!("/groups/subscriptions?group={group}"))
            .await?;
        let mut subscriptions = std::collections::HashMap::new();
        if let Some(items) = body["subscriptions"].as_array() {
            for item in items {
                let topic = item["topic"].as_str().unwrap_or_default().to_string();
                let expression = item["sub_string"].as_str().unwrap_or("*").to_string();
                subscriptions.insert(
                    topic,
                    pb::FilterExpression {
                        r#type: pb::FilterType::Tag as i32,
                        expression,
                    },
                );
            }
        }
        let mut properties = std::collections::HashMap::new();
        properties.insert("group".to_string(), group);
        properties.insert("clientId".to_string(), request.client_id);
        properties.insert(
            "subscriptionCount".to_string(),
            subscriptions.len().to_string(),
        );
        Ok(Response::new(GetConsumerRunningInfoResponse {
            status: Some(Self::ok()),
            consumer_running_info: Some(pb::ConsumerRunningInfo {
                properties,
                subscriptions,
                message_queue_table: Vec::new(),
                consume_status_table: std::collections::HashMap::new(),
            }),
        }))
    }

    async fn describe_subscription(
        &self,
        _request: Request<DescribeSubscriptionRequest>,
    ) -> Result<Response<DescribeSubscriptionResponse>, Status> {
        Ok(Response::new(DescribeSubscriptionResponse {
            status: Some(Self::ok()),
            client_subscription_info: Vec::new(),
        }))
    }

    async fn delete_subscription(
        &self,
        request: Request<DeleteSubscriptionRequest>,
    ) -> Result<Response<DeleteSubscriptionResponse>, Status> {
        {
            let request = request.into_inner();
            let topic = request
                .topic
                .as_ref()
                .map(|resource| resource.name.clone())
                .unwrap_or_default();
            let group = request
                .group
                .as_ref()
                .map(|resource| resource.name.clone())
                .unwrap_or_default();
            if topic.is_empty() || group.is_empty() {
                return Err(Status::invalid_argument("group and topic are required"));
            }
            self.admin_post(&format!(
                "/groups/delete-subscription?group={group}&topic={topic}"
            ))
            .await?;
            Ok(Response::new(DeleteSubscriptionResponse {
                status: Some(Self::ok()),
            }))
        }
    }

    async fn query_time_span(
        &self,
        request: Request<QueryTimeSpanRequest>,
    ) -> Result<Response<QueryTimeSpanResponse>, Status> {
        let topic = request
            .into_inner()
            .topics
            .first()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        let body = self
            .admin_get(&format!("/topics/time-span?topic={topic}"))
            .await?;
        let spans: Vec<pb::query_time_span_response::QueueTimeSpan> = body["spans"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .map(|item| pb::query_time_span_response::QueueTimeSpan {
                        message_queue: Some(pb::MessageQueue {
                            topic: Some(Resource {
                                resource_namespace: String::new(),
                                name: topic.clone(),
                            }),
                            id: item["queue"].as_i64().unwrap_or(0) as i32,
                            permission: Permission::ReadWrite as i32,
                            broker: Some(self.broker()),
                            accept_message_types: Vec::new(),
                        }),
                        min_timestamp: item["min_timestamp"].as_i64().unwrap_or(0),
                        max_timestamp: item["max_timestamp"].as_i64().unwrap_or(0),
                        consume_timestamp: 0,
                        delay_time_ms: 0,
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(Response::new(QueryTimeSpanResponse {
            status: Some(Self::ok()),
            queue_time_span_list: spans,
        }))
    }

    async fn print_thread_stack_trace(
        &self,
        _request: Request<PrintThreadStackTraceRequest>,
    ) -> Result<Response<PrintThreadStackTraceResponse>, Status> {
        Ok(Response::new(PrintThreadStackTraceResponse {
            status: Some(Self::ok()),
            thread_stack_trace: Some(format!("{:?}", std::backtrace::Backtrace::force_capture())),
        }))
    }

    async fn verify_message(
        &self,
        request: Request<VerifyMessageRequest>,
    ) -> Result<Response<VerifyMessageResponse>, Status> {
        let request = request.into_inner();
        let topic = request
            .topic
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        if topic.is_empty() || request.message_id.is_empty() {
            return Ok(Response::new(VerifyMessageResponse {
                status: Some(RmqStatus {
                    code: Code::BadRequest as i32,
                    message: "topic and message_id are required".to_string(),
                }),
            }));
        }
        let body = self
            .admin_get(&format!(
                "/messages/verify?topic={topic}&msg_id={}",
                request.message_id
            ))
            .await?;
        let found = body["found"].as_bool().unwrap_or(false);
        Ok(Response::new(VerifyMessageResponse {
            status: Some(RmqStatus {
                code: if found {
                    Code::Ok as i32
                } else {
                    Code::MessageNotFound as i32
                },
                message: if found {
                    String::new()
                } else {
                    "message not found".to_string()
                },
            }),
        }))
    }

    async fn reset_group_offset(
        &self,
        request: Request<ResetGroupOffsetRequest>,
    ) -> Result<Response<ResetGroupOffsetResponse>, Status> {
        let request = request.into_inner();
        let group = request
            .group
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        let topic = request
            .topic
            .as_ref()
            .map(|resource| resource.name.clone())
            .unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            return Err(Status::invalid_argument("group and topic are required"));
        }
        let timestamp = request
            .reset_timestamp
            .map(|ts| ts.seconds.saturating_mul(1000) + i64::from(ts.nanos) / 1_000_000)
            .unwrap_or(0);
        self.admin_post(&format!(
            "/groups/reset-offset-by-time?group={group}&topic={topic}&timestamp={timestamp}"
        ))
        .await?;
        Ok(Response::new(ResetGroupOffsetResponse {
            status: Some(Self::ok()),
        }))
    }
}

#[tonic::async_trait]
impl MessagingService for Proxy {
    type ReceiveMessageStream = ReceiveMessageStream;
    type PullMessageStream = PullMessageStream;
    type TelemetryStream = TelemetryStream;

    async fn send_message(
        &self,
        mut request: Request<SendMessageRequest>,
    ) -> Result<Response<SendMessageResponse>, Status> {
        // 5.5.1 proxy forwards the client metadata and always has a non-blank
        // client id. The local forwarding proxy generates one for legacy tests
        // or internal callers that omit it.
        let missing = request
            .metadata()
            .get("x-mq-client-id")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .unwrap_or_default()
            .is_empty();
        if missing {
            request.metadata_mut().insert(
                "x-mq-client-id",
                "mq-rs-proxy".parse().expect("valid ascii metadata"),
            );
        }
        let mut client = (*self.client).clone();
        client.send_message(request).await
    }

    async fn receive_message(
        &self,
        request: Request<ReceiveMessageRequest>,
    ) -> Result<Response<Self::ReceiveMessageStream>, Status> {
        let mut client = (*self.client).clone();
        let response = client
            .receive_message(with_default_client_id(request))
            .await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn ack_message(
        &self,
        request: Request<AckMessageRequest>,
    ) -> Result<Response<AckMessageResponse>, Status> {
        let mut client = (*self.client).clone();
        client.ack_message(with_default_client_id(request)).await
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
        client.query_assignment(with_default_client_id(request)).await
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let mut client = (*self.client).clone();
        client.heartbeat(with_default_client_id(request)).await
    }

    async fn change_invisible_duration(
        &self,
        request: Request<ChangeInvisibleDurationRequest>,
    ) -> Result<Response<ChangeInvisibleDurationResponse>, Status> {
        let mut client = (*self.client).clone();
        client.change_invisible_duration(with_default_client_id(request)).await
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
        let client_id = request
            .metadata()
            .get("x-mq-client-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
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
        let mut forwarded = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
        forwarded.metadata_mut().insert(
            "x-mq-client-id",
            client_id
                .unwrap_or_else(|| "mq-rs-proxy".to_string())
                .parse()
                .expect("valid ascii metadata"),
        );
        let response = client.telemetry(forwarded).await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn notify_client_termination(
        &self,
        request: Request<NotifyClientTerminationRequest>,
    ) -> Result<Response<NotifyClientTerminationResponse>, Status> {
        let mut client = (*self.client).clone();
        client.notify_client_termination(with_default_client_id(request)).await
    }

    async fn end_transaction(
        &self,
        request: Request<EndTransactionRequest>,
    ) -> Result<Response<EndTransactionResponse>, Status> {
        let mut client = (*self.client).clone();
        client.end_transaction(with_default_client_id(request)).await
    }

    async fn forward_message_to_dead_letter_queue(
        &self,
        request: Request<ForwardMessageToDeadLetterQueueRequest>,
    ) -> Result<Response<ForwardMessageToDeadLetterQueueResponse>, Status> {
        let mut client = (*self.client).clone();
        client.forward_message_to_dead_letter_queue(with_default_client_id(request)).await
    }

    async fn get_offset(
        &self,
        request: Request<GetOffsetRequest>,
    ) -> Result<Response<GetOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.get_offset(with_default_client_id(request)).await
    }

    async fn update_offset(
        &self,
        request: Request<UpdateOffsetRequest>,
    ) -> Result<Response<UpdateOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.update_offset(with_default_client_id(request)).await
    }

    async fn query_offset(
        &self,
        request: Request<QueryOffsetRequest>,
    ) -> Result<Response<QueryOffsetResponse>, Status> {
        let mut client = (*self.client).clone();
        client.query_offset(with_default_client_id(request)).await
    }

    async fn pull_message(
        &self,
        request: Request<PullMessageRequest>,
    ) -> Result<Response<Self::PullMessageStream>, Status> {
        let mut client = (*self.client).clone();
        let response = client
            .pull_message(with_default_client_id(request))
            .await?;
        Ok(Response::new(Box::pin(response.into_inner())))
    }

    async fn recall_message(
        &self,
        request: Request<RecallMessageRequest>,
    ) -> Result<Response<RecallMessageResponse>, Status> {
        let mut client = (*self.client).clone();
        client.recall_message(with_default_client_id(request)).await
    }

    async fn sync_lite_subscription(
        &self,
        request: Request<SyncLiteSubscriptionRequest>,
    ) -> Result<Response<SyncLiteSubscriptionResponse>, Status> {
        let mut client = (*self.client).clone();
        client.sync_lite_subscription(with_default_client_id(request)).await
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
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (filter_layer, reload_handle) = reload::Layer::new(filter);
    let _ = LOG_RELOAD.set(reload_handle);
    Registry::default()
        .with(filter_layer)
        .with(tracing_subscriber::fmt::layer())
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
        broker_admin: args.broker_admin.clone(),
    };
    tracing::info!(
        listen = %args.grpc_listen,
        broker = %args.broker_grpc,
        "mq-proxy listening (Phase 1 scaffolding)"
    );
    Server::builder()
        .add_service(MessagingServiceServer::new(proxy.clone()))
        .add_service(AdminServer::new(proxy))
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
