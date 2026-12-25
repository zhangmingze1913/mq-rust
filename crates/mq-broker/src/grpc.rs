//! gRPC services: 5.x Messaging API plus admin/telemetry.
//! gRPC 服务：5.x Messaging API 与管理/遥测接口。
//!
//! The same server exposes the RocketMQ 5.x `MessagingService` (send/receive/ack/
//! offsets/transactions) and the admin RPCs. TLS and the ACL layer are applied at
//! the transport boundary, matching the Remoting side.
//! 同一服务同时暴露 RocketMQ 5.x `MessagingService`（发送/接收/ack/位点/事务）与
//! 管理 RPC；TLS 与 ACL 在传输边界生效，与 Remoting 侧一致。

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use md5::Digest as _;
use mq_protocol::message::StoredMessage;
use tonic::{Request, Response, Status};

use crate::metrics::Metrics;
use crate::pop::{decode_receipt, encode_receipt};
use crate::store::BrokerStore;

pub mod proto {
    include!("grpc_generated.rs");
}

use proto::admin_server::{Admin, AdminServer};
use proto::{
    HealthRequest, HealthResponse, IndexMessage, IndexQueryRequest, IndexQueryResponse,
    PullMessageRequest, PullMessageResponse, SendMessageRequest, SendMessageResponse, StatsRequest,
    StatsResponse, TxStatusRequest, TxStatusResponse,
};

#[derive(Clone)]
pub struct AdminSvc {
    store: Arc<BrokerStore>,
    metrics: Arc<Metrics>,
}

/// Minimal `apache.rocketmq.v2.MessagingService` data plane (SendMessage only).
#[allow(clippy::result_large_err, clippy::large_enum_variant)]
pub mod messaging {
    include!(concat!(env!("OUT_DIR"), "/apache.rocketmq.v2.rs"));
}

use messaging::admin_server::{Admin as MqAdmin, AdminServer as MqAdminServer};
use messaging::messaging_service_server::{MessagingService, MessagingServiceServer};

/// A gRPC client that has sent at least one heartbeat.
#[derive(Clone, Debug)]
struct ClientEntry {
    client_id: String,
    group: String,
    client_type: i32,
    egress_ip: String,
    last_seen_ms: i64,
}

type ClientRegistry = Arc<std::sync::Mutex<Vec<ClientEntry>>>;
type AckedKey = (String, String, i32, i64);
type AckedOffsets = Arc<std::sync::Mutex<std::collections::HashSet<AckedKey>>>;

/// Clients that stop heartbeating are dropped after this many milliseconds.
fn client_ttl_ms() -> i64 {
    std::env::var("MQ_GRPC_CLIENT_TTL_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(120_000)
}

fn filter_type(expression_type: &str) -> i32 {
    if expression_type.eq_ignore_ascii_case("SQL92") || expression_type.eq_ignore_ascii_case("SQL")
    {
        messaging::FilterType::Sql as i32
    } else {
        messaging::FilterType::Tag as i32
    }
}

fn prune_clients(registry: &ClientRegistry) {
    let ttl = client_ttl_ms();
    let now = mq_common::now_ms();
    registry
        .lock()
        .unwrap()
        .retain(|client| now - client.last_seen_ms <= ttl);
}

/// (group, topic, queueId, offset) -> delivery attempt count.
#[allow(clippy::type_complexity)]
type DeliveryAttempts =
    Arc<std::sync::Mutex<std::collections::HashMap<(String, String, i32, i64), i32>>>;

#[derive(Clone)]
struct InvisibleEntry {
    group: String,
    topic: String,
    queue_id: i32,
    offset: i64,
    visible_at: std::time::Instant,
}

/// Server stream for ReceiveMessage. Leases are reserved while scanning (so
/// concurrent receives cannot hand out the same offset) but any lease whose
/// frame never got yielded is recycled when the stream is dropped, e.g. when the
/// client cancels the RPC mid-batch.
pub struct ReceiveStream {
    frames: std::vec::IntoIter<Result<messaging::ReceiveMessageResponse, Status>>,
    leases: std::vec::IntoIter<Option<InvisibleEntry>>,
    invisible: Arc<std::sync::Mutex<Vec<InvisibleEntry>>>,
}

impl ReceiveStream {
    fn new(
        invisible: Arc<std::sync::Mutex<Vec<InvisibleEntry>>>,
        frames: Vec<Result<messaging::ReceiveMessageResponse, Status>>,
        leases: Vec<Option<InvisibleEntry>>,
    ) -> Self {
        Self {
            frames: frames.into_iter(),
            leases: leases.into_iter(),
            invisible,
        }
    }
}

impl tokio_stream::Stream for ReceiveStream {
    type Item = Result<messaging::ReceiveMessageResponse, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.frames.next() {
            Some(frame) => {
                // The frame is being handed to the transport: keep its lease.
                let _ = self.leases.next();
                std::task::Poll::Ready(Some(frame))
            }
            None => std::task::Poll::Ready(None),
        }
    }
}

impl Drop for ReceiveStream {
    fn drop(&mut self) {
        // Frames that never reached the client must not keep their offsets
        // invisible.
        let pending: Vec<InvisibleEntry> = self.leases.by_ref().flatten().collect();
        if pending.is_empty() {
            return;
        }
        let mut invisible = self.invisible.lock().unwrap();
        invisible.retain(|item| {
            !pending.iter().any(|lease| {
                lease.group == item.group
                    && lease.topic == item.topic
                    && lease.queue_id == item.queue_id
                    && lease.offset == item.offset
            })
        });
    }
}

#[derive(Clone)]
pub struct MessagingSvc {
    store: Arc<BrokerStore>,
    advertise: Arc<String>,
    /// Messages delivered but not yet acked, with their redelivery deadline.
    invisible: Arc<std::sync::Mutex<Vec<InvisibleEntry>>>,
    /// gRPC clients observed through Heartbeat.
    clients: ClientRegistry,
    /// Last request_timeout (ms) sent by each client through Telemetry Settings.
    client_request_timeouts:
        Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
    /// ClientType observed through Telemetry Settings / Heartbeat (5.5.1 ctx).
    client_types: Arc<std::sync::Mutex<std::collections::HashMap<String, i32>>>,
    /// Telemetry Settings per client id (5.5.1 GrpcClientSettingsManager).
    client_settings: Arc<std::sync::Mutex<std::collections::HashMap<String, messaging::Settings>>>,
    /// Present when `MQ_GRPC_ACL_FILE` is configured.
    auth: Option<Arc<crate::grpc_auth::GrpcAuth>>,
    /// Wakes parked long-poll receives when a message is appended.
    delivery_notify: Arc<tokio::sync::Notify>,
    /// Consumer groups treated as FIFO (CLI/config; empty falls back to env).
    fifo_groups: Arc<Vec<String>>,
    /// Delivered-but-unacked attempt counter per (group, topic, queue, offset).
    delivery_attempts: DeliveryAttempts,
    /// Offsets acked but not yet covered by the contiguous queue commit.
    acked: AckedOffsets,
}

/// True when `group` is configured as FIFO (CLI/config list wins, env fallback).
fn is_fifo_group(config: &[String], group: &str) -> bool {
    if config.is_empty() {
        grpc_fifo_groups()
            .iter()
            .any(|candidate| candidate == group)
    } else {
        config.iter().any(|candidate| candidate == group)
    }
}

/// Consumer groups treated as FIFO (`MQ_GRPC_FIFO_GROUPS`, comma separated).
fn grpc_fifo_groups() -> Vec<String> {
    std::env::var("MQ_GRPC_FIFO_GROUPS")
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|group| !group.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Long-polling window for gRPC `ReceiveMessage`; 0 disables holding. Read on
/// every call so tests can vary it per broker process.
/// Parse the client's `grpc-timeout` header (gRPC wire format: digits + unit).
fn client_deadline_budget(metadata: &tonic::metadata::MetadataMap) -> Option<std::time::Duration> {
    let value = metadata.get("grpc-timeout")?.to_str().ok()?;
    let (digits, unit) = value.split_at(value.len().checked_sub(1)?);
    let amount: u64 = digits.parse().ok()?;
    let unit_ns: u64 = match unit {
        "H" => 3_600_000_000_000,
        "M" => 60_000_000_000,
        "S" => 1_000_000_000,
        "m" => 1_000_000,
        "u" => 1_000,
        "n" => 1,
        _ => return None,
    };
    Some(std::time::Duration::from_nanos(
        amount.saturating_mul(unit_ns),
    ))
}

fn grpc_long_poll_ms() -> u64 {
    std::env::var("MQ_GRPC_LONG_POLL_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(15_000)
}

/// 5.5.1 consumer POP maxAttempts: subscription group retryMaxTimes (16) + 1.
fn grpc_consumer_max_attempts() -> i32 {
    std::env::var("MQ_GRPC_MAX_ATTEMPTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|limit| *limit > 0)
        .unwrap_or(17)
}

fn proto_duration_ms(duration: &prost_types::Duration) -> u64 {
    let ms = duration.seconds.max(0) * 1_000 + i64::from(duration.nanos.max(0)) / 1_000_000;
    ms.max(0) as u64
}

fn duration_ms(value: &Option<prost_types::Duration>, default: u64) -> u64 {
    value
        .as_ref()
        .map(proto_duration_ms)
        .unwrap_or(default)
}

fn polling_error_code(client_version: Option<&str>) -> messaging::Code {
    // 5.5.1: ILLEGAL_POLLING_TIME for clients >= 5.0.3, BAD_REQUEST otherwise.
    match client_version {
        Some(version) if "5.0.3" <= version => messaging::Code::IllegalPollingTime,
        _ => messaging::Code::BadRequest,
    }
}

fn grpc_reserved_property(key: &str) -> bool {
    matches!(
        key,
        "TRACE_ON"
            | "MSG_REGION"
            | "KEYS"
            | "TAGS"
            | "WAIT"
            | "DELAY"
            | "RETRY_TOPIC"
            | "ORIGIN_GROUP"
            | "REAL_TOPIC"
            | "REAL_QID"
            | "TRAN_MSG"
            | "PGROUP"
            | "MIN_OFFSET"
            | "MAX_OFFSET"
            | "BUYER_ID"
            | "ORIGIN_MESSAGE_ID"
            | "TRANSFER_FLAG"
            | "CORRECTION_FLAG"
            | "MQ2_FLAG"
            | "RECONSUME_TIME"
            | "UNIQ_KEY"
            | "MAX_RECONSUME_TIMES"
            | "CONSUME_START_TIMESTAMP"
            | "POP_CK"
            | "POP_CK_OFFSET"
            | "FIRST_POP_TIME"
            | "TRAN_PREPARED_QUEUE_OFFSET"
            | "DUP_INFO"
            | "EXTEND_UNIQ_INFO"
            | "INSTANCE_ID"
            | "CORRELATION_ID"
            | "REPLY_TO_CLIENT"
            | "MESSAGE_TTL"
            | "REPLY_MESSAGE_ARRIVE_TIME"
            | "PUSH_REPLY_TIME"
            | "CLUSTER"
            | "MESSAGE_TYPE"
            | "INNER_MULTI_QUEUE_OFFSET"
            | "TIMER_DELAY_MS"
            | "TIMER_DELAY_SEC"
            | "TIMER_DELIVER_MS"
            | "TIMER_ENQUEUE_MS"
            | "TIMER_DEQUEUE_MS"
            | "TIMER_ROLL_TIMES"
            | "TIMER_OUT_MS"
            | "TIMER_DEL_UNIQKEY"
            | "TIMER_DELAY_LEVEL"
            | "__BORNHOST"
            | "BORN_TIMESTAMP"
            | "DLQ_ORIGIN_TOPIC"
            | "DLQ_ORIGIN_MESSAGE_ID"
            | "__CRC32#"
            | "PRIORITY"
            | "LITE_TOPIC"
    )
}

/// Match 5.x receive filter expressions against a stored message.
fn matches_grpc_filter(filter: Option<&messaging::FilterExpression>, properties: &str) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    let expression = filter.expression.as_str();
    if expression.is_empty() || expression == "*" {
        return true;
    }
    if filter.r#type == messaging::FilterType::Sql as i32 {
        return crate::filter::matches_sql92(properties, expression);
    }
    let tag = mq_protocol::message::property_value(properties, "TAGS").unwrap_or_default();
    expression
        .split("||")
        .map(str::trim)
        .filter(|candidate| !candidate.is_empty())
        .any(|candidate| candidate == tag)
}

fn client_type_name(value: i32) -> &'static str {
    match value {
        x if x == messaging::ClientType::Producer as i32 => "PRODUCER",
        x if x == messaging::ClientType::PushConsumer as i32 => "PUSH_CONSUMER",
        x if x == messaging::ClientType::SimpleConsumer as i32 => "SIMPLE_CONSUMER",
        x if x == messaging::ClientType::PullConsumer as i32 => "PULL_CONSUMER",
        x if x == messaging::ClientType::LitePushConsumer as i32 => "LITE_PUSH_CONSUMER",
        x if x == messaging::ClientType::LiteSimpleConsumer as i32 => "LITE_SIMPLE_CONSUMER",
        _ => "CLIENT_TYPE_UNSPECIFIED",
    }
}

fn grpc_ua_language(value: i32) -> &'static str {
    match value {
        1 => "JAVA",
        2 => "CPP",
        3 => "DOT_NET",
        4 => "GOLANG",
        5 => "RUST",
        6 => "PYTHON",
        7 => "PHP",
        8 => "NODE_JS",
        9 => "RUBY",
        10 => "OBJECTIVE_C",
        11 => "DART",
        12 => "KOTLIN",
        _ => "UNKNOWN",
    }
}

fn grpc_status(code: messaging::Code, message: impl Into<String>) -> messaging::Status {
    messaging::Status {
        code: code as i32,
        message: message.into(),
    }
}

/// Read the optional `x-mq-client-id` metadata used by the gRPC proxy.
fn request_client_id<T>(request: &Request<T>) -> String {
    request
        .metadata()
        .get("x-mq-client-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

/// 5.5.1 `GrpcMessagingApplication.validateContext` status for a blank
/// `x-mq-client-id`. The explicit test-only opt-out keeps legacy fixtures
/// that call the service without metadata working.
fn client_id_required_status<T>(request: &Request<T>) -> Option<messaging::Status> {
    if std::env::var("MQ_GRPC_LEGACY_ALLOW_MISSING_CLIENT_ID").as_deref() == Ok("1") {
        return None;
    }
    if request_client_id(request).trim().is_empty() {
        Some(messaging::Status {
            code: 40017,
            message: "client id cannot be empty".to_string(),
        })
    } else {
        None
    }
}

/// Return a 5.5.1 CLIENT_ID_REQUIRED response with an empty payload.
macro_rules! require_client_id {
    ($request:expr, $response:ty) => {
        if let Some(status) = client_id_required_status(&$request) {
            let mut response = <$response>::default();
            response.status = Some(status);
            return Ok(Response::new(response));
        }
    };
}

fn status_ok() -> messaging::Status {
    grpc_status(messaging::Code::Ok, "")
}

fn grpc_system_topic(name: &str) -> bool {
    matches!(
        name,
        "TBW102"
            | "SCHEDULE_TOPIC_XXXX"
            | "BenchmarkTest"
            | "RMQ_SYS_TRANS_HALF_TOPIC"
            | "RMQ_SYS_TRACE_TOPIC"
            | "RMQ_SYS_TRANS_OP_HALF_TOPIC"
            | "RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC"
            | "SELF_TEST_TOPIC"
            | "OFFSET_MOVED_EVENT"
            | "RMQ_SYS_ROCKSDB_OFFSET_TOPIC"
            | "RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC"
            | "RMQ_SYS_ROCKSDB_TRANS_OP_HALF_TOPIC"
    )
}

fn grpc_validate_topic(name: &str) -> Option<String> {
    if name.trim().is_empty() {
        return Some("The specified topic is blank".into());
    }
    if name.chars().count() > 127 {
        return Some("The specified topic is longer than topic max length 127.".into());
    }
    if !name.chars().all(|ch| {
        matches!(ch, '%' | '|' | 'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-')
    }) {
        return Some(format!(
            "The specified topic[{name}] contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$"
        ));
    }
    if grpc_system_topic(name) {
        return Some("cannot access system topic".into());
    }
    None
}

fn grpc_validate_group(name: &str) -> Option<String> {
    if name.trim().is_empty() {
        return Some("the specified group is blank".into());
    }
    if name.chars().count() > 120 {
        return Some(format!(
            "the specified group[{name}] is longer than group max length: 120."
        ));
    }
    if !name.chars().all(|ch| {
        matches!(ch, '%' | '|' | 'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-')
    }) {
        return Some(format!(
            "the specified group[{name}] contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$"
        ));
    }
    if name.starts_with("CID_RMQ_SYS_") {
        return Some("cannot use system consumer group".into());
    }
    None
}

fn grpc_has_control(text: &str) -> bool {
    text.chars().any(|ch| ch.is_control())
}

fn grpc_send_message_type_name(system: &messaging::SystemProperties, now: i64) -> &'static str {
    if system.message_type == messaging::MessageType::Transaction as i32 {
        "TRANSACTION"
    } else if delay_due_ms(system, now).is_some() {
        "DELAY"
    } else if system
        .message_group
        .as_deref()
        .is_some_and(|group| !group.is_empty())
    {
        "FIFO"
    } else if system.priority.is_some() {
        "PRIORITY"
    } else if system
        .lite_topic
        .as_deref()
        .is_some_and(|lite_topic| !lite_topic.is_empty())
    {
        "LITE"
    } else {
        "NORMAL"
    }
}

fn grpc_validate_lite_topic(lite_topic: &str) -> Option<String> {
    if lite_topic.trim().is_empty() {
        return Some("lite topic cannot be the char sequence of whitespace".into());
    }
    if lite_topic.len() > 64 {
        return Some("lite topic exceed the max size 64".into());
    }
    if !lite_topic
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        return Some(
            "lite topic can only contain alphanumeric characters, hyphens(-), and underscores(_)"
                .into(),
        );
    }
    None
}

fn grpc_validate_send_message(
    user: &std::collections::HashMap<String, String>,
    system: &messaging::SystemProperties,
    body_len: usize,
    now: i64,
) -> Option<(messaging::Code, String)> {
    if body_len == 0 {
        return Some((
            messaging::Code::MessageBodyEmpty,
            "message body cannot be empty".into(),
        ));
    }
    if body_len > 4 * 1024 * 1024 {
        return Some((
            messaging::Code::MessageBodyTooLarge,
            "message body cannot exceed the max 4194304".into(),
        ));
    }
    if user.len() > 128 {
        return Some((
            messaging::Code::MessagePropertiesTooLarge,
            "too many user properties, max is 128".into(),
        ));
    }
    let mut property_size = 0usize;
    for (key, value) in user {
        if grpc_reserved_property(key) {
            return Some((
                messaging::Code::IllegalMessagePropertyKey,
                format!("property is used by system: {key}"),
            ));
        }
        if grpc_has_control(key) {
            return Some((
                messaging::Code::IllegalMessagePropertyKey,
                "the key of property cannot contain control character".into(),
            ));
        }
        if grpc_has_control(value) {
            return Some((
                messaging::Code::IllegalMessagePropertyKey,
                "the value of property cannot contain control character".into(),
            ));
        }
        property_size += key.len() + value.len();
    }
    if let Some(tag) = &system.tag {
        if !tag.is_empty() && tag.trim().is_empty() {
            return Some((
                messaging::Code::IllegalMessageTag,
                "tag cannot be the char sequence of whitespace".into(),
            ));
        }
        if tag.contains('|') {
            return Some((
                messaging::Code::IllegalMessageTag,
                "tag cannot contain '|'".into(),
            ));
        }
        if grpc_has_control(tag) {
            return Some((
                messaging::Code::IllegalMessageTag,
                "tag cannot contain control character".into(),
            ));
        }
        property_size += tag.len();
    }
    for key in &system.keys {
        if !key.is_empty() && key.trim().is_empty() {
            return Some((
                messaging::Code::IllegalMessageKey,
                "key cannot be the char sequence of whitespace".into(),
            ));
        }
        if !key.is_empty() && grpc_has_control(key) {
            return Some((
                messaging::Code::IllegalMessageKey,
                "key cannot contain control character".into(),
            ));
        }
        property_size += key.len();
    }
    if property_size > 16 * 1024 {
        return Some((
            messaging::Code::MessagePropertiesTooLarge,
            "the total size of user property is too large, max is 16384".into(),
        ));
    }
    if system.message_id.trim().is_empty() {
        return Some((
            messaging::Code::IllegalMessageId,
            "message id cannot be empty".into(),
        ));
    }
    let is_transaction = system.message_type == messaging::MessageType::Transaction as i32;
    if is_transaction && system.delivery_timestamp.is_some() {
        return Some((
            messaging::Code::BadRequest,
            "transaction message cannot set delivery timestamp".into(),
        ));
    }
    if let Some(recovery) = &system.orphaned_transaction_recovery_duration {
        let seconds = recovery.seconds + i64::from(recovery.nanos) / 1_000_000_000;
        if seconds > 3_600 {
            return Some((
                messaging::Code::BadRequest,
                "the max transaction recovery time of message is too large, max is 3600".into(),
            ));
        }
    }
    if let Some(group) = &system.message_group {
        if !group.is_empty() && group.trim().is_empty() {
            return Some((
                messaging::Code::IllegalMessageGroup,
                "message group cannot be the char sequence of whitespace".into(),
            ));
        }
        if !group.is_empty() && group.len() >= 64 {
            return Some((
                messaging::Code::IllegalMessageGroup,
                "message group exceed the max size 64".into(),
            ));
        }
        if grpc_has_control(group) {
            return Some((
                messaging::Code::IllegalMessageGroup,
                "message group cannot contain control character".into(),
            ));
        }
    }
    if let Some(lite_topic) = &system.lite_topic {
        if !lite_topic.is_empty() {
            if let Some(error) = grpc_validate_lite_topic(lite_topic) {
                return Some((messaging::Code::IllegalLiteTopic, error));
            }
        }
    }
    if let Some(delivery) = &system.delivery_timestamp {
        let timestamp = timestamp_ms(&Some(*delivery), now);
        if timestamp > now + 86_400_000 {
            return Some((
                messaging::Code::IllegalDeliveryTime,
                "the max delay time of message is too large, max is 86400000".into(),
            ));
        }
    }
    None
}

fn grpc_validate_filter(filter: Option<&messaging::FilterExpression>) -> Option<String> {
    let filter = filter?;
    // 5.5.1 FilterAPI.build: TAG accepts any string (splitting on `||` and
    // dropping empty parts); SQL rejects only an empty expression.
    if filter.r#type == messaging::FilterType::Sql as i32 && filter.expression.is_empty() {
        return Some("Expression can't be null! SQL92".into());
    }
    None
}

/// 5.5.1 receive: invisible time must be within [10s, 12h].
fn grpc_validate_receive_invisible(duration: &Option<prost_types::Duration>) -> Option<String> {
    let ms = duration.as_ref().map(proto_duration_ms).unwrap_or(0);
    if ms < 10_000 {
        return Some("the invisibleTime is too small. min is 10000".into());
    }
    if ms > 43_200_000 {
        return Some("the invisibleTime is too large. max is 43200000".into());
    }
    None
}

fn timestamp_ms(timestamp: &Option<prost_types::Timestamp>, fallback: i64) -> i64 {
    timestamp
        .as_ref()
        .map(|value| value.seconds * 1_000 + i64::from(value.nanos) / 1_000_000)
        .unwrap_or(fallback)
}

fn rocketmq_properties(
    user: &std::collections::HashMap<String, String>,
    system: &messaging::SystemProperties,
    msg_id: &str,
) -> String {
    let user_bytes: usize = user.iter().map(|(k, v)| k.len() + v.len() + 2).sum();
    let tag_bytes = system.tag.as_deref().map_or(0, |tag| tag.len() + 6);
    let mut out = String::with_capacity(
        64 + msg_id.len() + user_bytes + tag_bytes,
    );
    let mut push = |key: &str, value: &str| {
        out.push_str(key);
        out.push('\u{1}');
        out.push_str(value);
        out.push('\u{2}');
    };
    for (key, value) in user {
        push(key, value);
    }
    if let Some(tag) = system.tag.as_deref().filter(|tag| !tag.is_empty()) {
        push("TAGS", tag);
    }
    if !system.keys.is_empty() {
        push("KEYS", &system.keys.join(" "));
    }
    if let Some(group) = system
        .message_group
        .as_deref()
        .filter(|group| !group.is_empty())
    {
        // RocketMQ 5.5.1 stores the FIFO sharding key as __SHARDINGKEY.
        push("__SHARDINGKEY", group);
    }
    if let Some(trace) = system.trace_context.as_deref().filter(|trace| !trace.is_empty()) {
        push("TRACE_CONTEXT", trace);
    }
    if let Some(priority) = system.priority {
        push("_SYS_MSG_PRIORITY_", &priority.to_string());
    }
    if let Some(lite_topic) = system
        .lite_topic
        .as_deref()
        .filter(|lite_topic| !lite_topic.is_empty())
    {
        push("__LITE_TOPIC", lite_topic);
    }
    push("UNIQ_KEY", msg_id);
    out
}

fn parse_properties(properties: &str) -> Vec<(String, String)> {
    properties
        .split('\u{2}')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            pair.split_once('\u{1}')
                .map(|(key, value)| (key.to_string(), value.to_string()))
        })
        .collect()
}

/// Delay due time for a message: 5.x encodes delays only through
/// `delivery_timestamp`; values in the past mean "deliver now".
fn delay_due_ms(system: &messaging::SystemProperties, now: i64) -> Option<i64> {
    let delivery = system.delivery_timestamp.as_ref()?;
    let due = delivery
        .seconds
        .saturating_mul(1_000)
        .saturating_add(i64::from(delivery.nanos) / 1_000_000);
    (due > now).then_some(due)
}

fn millis_to_timestamp(ms: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: ms.div_euclid(1_000),
        nanos: (ms.rem_euclid(1_000) * 1_000_000) as i32,
    }
}

fn message_to_proto(group: &str, msg: StoredMessage, delivery_attempt: i32) -> messaging::Message {
    let pairs = parse_properties(&msg.properties);
    let mut user_properties = std::collections::HashMap::new();
    let mut tag = None;
    let mut keys = Vec::new();
    let mut message_group = None;
    let mut trace_context = None;
    let mut lite_topic = None;
    let mut priority = None;
    let mut is_transaction = false;
    let mut is_delay = false;
    let mut is_priority = false;
    let mut is_lite = false;
    let mut display_topic = None;
    let mut delivery_timestamp_ms = None;
    for (key, value) in pairs {
        match key.as_str() {
            "__LMQ_BIND_TOPIC" => display_topic = Some(value),
            "TAGS" => tag = Some(value),
            "KEYS" => keys = value.split_whitespace().map(str::to_string).collect(),
            "MESSAGE_GROUP" | "__SHARDINGKEY" => message_group = Some(value),
            "TRACE_CONTEXT" => trace_context = Some(value),
            "_SYS_MSG_PRIORITY_" => {
                is_priority = true;
                priority = value.parse::<i32>().ok();
            }
            "__LITE_TOPIC" => {
                is_lite = true;
                lite_topic = Some(value);
            }
            "TRAN_MSG" => is_transaction = value.eq_ignore_ascii_case("true"),
            "TIMER_DELIVER_MS" => {
                is_delay = true;
                delivery_timestamp_ms = value.parse::<i64>().ok();
            }
            "TIMER_DELAY_MS" => {
                is_delay = true;
                delivery_timestamp_ms = value
                    .parse::<i64>()
                    .ok()
                    .map(|delay| mq_common::now_ms() + delay);
            }
            "TIMER_DELAY_SEC" => {
                is_delay = true;
                delivery_timestamp_ms = value
                    .parse::<i64>()
                    .ok()
                    .map(|seconds| mq_common::now_ms() + seconds.saturating_mul(1_000));
            }
            "DELAY_LEVEL" => is_delay = true,
            "UNIQ_KEY" => {}
            _ => {
                user_properties.insert(key, value);
            }
        }
    }
    let message_type = if is_transaction {
        messaging::MessageType::Transaction
    } else if is_delay {
        messaging::MessageType::Delay
    } else if message_group.is_some() {
        messaging::MessageType::Fifo
    } else if is_priority {
        messaging::MessageType::Priority
    } else if is_lite {
        messaging::MessageType::Lite
    } else {
        messaging::MessageType::Normal
    };
    let receipt_handle = encode_receipt(group, &msg.topic, msg.queue_id, msg.queue_offset);
    let mut hasher = md5::Md5::new();
    hasher.update(&msg.body);
    let body_digest = messaging::Digest {
        r#type: messaging::DigestType::Md5 as i32,
        // 5.5.1 BinaryUtil.generateMd5: uppercase hex, zero padded.
        checksum: hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect(),
    };
    messaging::Message {
        topic: Some(messaging::Resource {
            resource_namespace: String::new(),
            name: display_topic.unwrap_or_else(|| msg.topic.clone()),
        }),
        user_properties,
        system_properties: Some(messaging::SystemProperties {
            tag,
            keys,
            message_id: msg.msg_id,
            body_digest: Some(body_digest),
            body_encoding: if msg.sys_flag & 0x1 != 0 {
                messaging::Encoding::Gzip as i32
            } else {
                messaging::Encoding::Identity as i32
            },
            message_type: message_type as i32,
            born_timestamp: Some(millis_to_timestamp(msg.born_timestamp)),
            born_host: String::new(),
            store_timestamp: Some(millis_to_timestamp(msg.store_timestamp)),
            store_host: String::new(),
            delivery_timestamp: delivery_timestamp_ms.map(millis_to_timestamp),
            receipt_handle: Some(receipt_handle),
            queue_id: msg.queue_id,
            queue_offset: Some(msg.queue_offset),
            invisible_duration: None,
            delivery_attempt: Some(delivery_attempt.max(1)),
            message_group,
            trace_context,
            orphaned_transaction_recovery_duration: None,
            dead_letter_queue: None,
            lite_topic,
            priority,
        }),
        body: msg.body.to_vec(),
    }
}

fn status_frame(
    code: messaging::Code,
    message: impl Into<String>,
) -> messaging::ReceiveMessageResponse {
    messaging::ReceiveMessageResponse {
        content: Some(messaging::receive_message_response::Content::Status(
            grpc_status(code, message),
        )),
    }
}

/// Broker-side settings sent back over telemetry, mirroring what a 5.x broker
/// advertises to clients: a body-size limit for producers and batch/long-poll
/// hints for consumers.
fn retry_policy(
    max_attempts: i32,
    initial_ms: i64,
    max_ms: i64,
    multiplier: f32,
) -> messaging::RetryPolicy {
    messaging::RetryPolicy {
        max_attempts,
        strategy: Some(messaging::retry_policy::Strategy::ExponentialBackoff(
            messaging::ExponentialBackoff {
                initial: Some(prost_types::Duration {
                    seconds: initial_ms / 1_000,
                    nanos: ((initial_ms % 1_000) * 1_000_000) as i32,
                }),
                max: Some(prost_types::Duration {
                    seconds: max_ms / 1_000,
                    nanos: ((max_ms % 1_000) * 1_000_000) as i32,
                }),
                multiplier,
            },
        )),
    }
}

/// Broker-side settings sent back over telemetry, mirroring 5.5.1
/// `GrpcClientSettingsManager`: the client's own settings are echoed with
/// server-controlled publishing/subscription/backoff overrides.
fn server_settings(
    client: &messaging::Settings,
    fifo_groups: &[String],
    store: &BrokerStore,
) -> messaging::Settings {
    let client_type = client.client_type.unwrap_or(0);
    let mut settings = client.clone();
    settings.client_type = Some(client_type);
    if client_type == messaging::ClientType::Producer as i32 {
        let topics = match &client.pub_sub {
            Some(messaging::settings::PubSub::Publishing(publishing)) => {
                publishing.topics.clone()
            }
            _ => Vec::new(),
        };
        settings.pub_sub = Some(messaging::settings::PubSub::Publishing(
            messaging::Publishing {
                topics,
                max_body_size: 4 * 1024 * 1024,
                // Every mq-rs topic accepts all message types (effectively
                // TopicMessageType.MIXED), so clients can safely validate.
                validate_message_type: true,
            },
        ));
        settings.backoff_policy = Some(retry_policy(3, 10, 1_000, 2.0));
    } else if client_type == messaging::ClientType::PushConsumer as i32
        || client_type == messaging::ClientType::SimpleConsumer as i32
        || client_type == messaging::ClientType::LitePushConsumer as i32
        || client_type == messaging::ClientType::LiteSimpleConsumer as i32
    {
        let (group, subscriptions) = match &client.pub_sub {
            Some(messaging::settings::PubSub::Subscription(subscription)) => {
                (subscription.group.clone(), subscription.subscriptions.clone())
            }
            _ => (None, Vec::new()),
        };
        let group_name = group
            .as_ref()
            .map(|resource| resource.name.as_str())
            .unwrap_or_default();
        // CLI/config wins; an empty list keeps the env fallback for tests.
        // Admin-configured consumeMessageOrderly also marks the group FIFO.
        let fifo = is_fifo_group(fifo_groups, group_name)
            || store.group_consume_orderly(group_name);
        settings.pub_sub = Some(messaging::settings::PubSub::Subscription(
            messaging::Subscription {
                group,
                subscriptions,
                fifo: Some(fifo),
                // 5.5.1 ProxyConfig grpcClientConsumerLongPollingBatchSize=32
                // even for FIFO consumer groups.
                receive_batch_size: Some(32),
                long_polling_timeout: Some(prost_types::Duration {
                    seconds: 20,
                    nanos: 0,
                }),
                // 5.5.1 GrpcClientSettingsManager.mergeSubscriptionData:
                // lite.sub.client.quota default 2000, ProxyConfig maxLiteTopicSize 64.
                lite_subscription_quota: Some(2000),
                max_lite_topic_size: Some(64),
            },
        ));
        // 5.5.1: maxAttempts = subscription group retryMaxTimes (16) + 1.
        settings.backoff_policy = Some(retry_policy(
            grpc_consumer_max_attempts(),
            5_000,
            7_200_000,
            2.0,
        ));
    }
    settings
}

fn advertise_endpoints(advertise: &str) -> messaging::Endpoints {
    let trimmed = advertise
        .trim_start_matches("http://")
        .trim_start_matches("https://");
    let (host, port) = trimmed
        .rsplit_once(':')
        .map(|(host, port)| (host.to_string(), port.parse::<i32>().unwrap_or(0)))
        .unwrap_or((trimmed.to_string(), 0));
    messaging::Endpoints {
        scheme: messaging::AddressScheme::IPv4 as i32,
        addresses: vec![messaging::Address { host, port }],
    }
}

impl MessagingSvc {
    /// One queue entry per configured queue, with this broker as owner.
    fn queues_of(&self, topic: &str) -> Vec<messaging::MessageQueue> {
        let broker = messaging::Broker {
            name: self.advertise.to_string(),
            id: 0,
            endpoints: Some(advertise_endpoints(&self.advertise)),
        };
        let accept_message_types = match self.store.topic_message_type(topic).as_str() {
            "NORMAL" => vec![messaging::MessageType::Normal as i32],
            "FIFO" => vec![messaging::MessageType::Fifo as i32],
            "DELAY" => vec![messaging::MessageType::Delay as i32],
            "TRANSACTION" => vec![messaging::MessageType::Transaction as i32],
            "LITE" => vec![messaging::MessageType::Lite as i32],
            "PRIORITY" => vec![messaging::MessageType::Priority as i32],
            _ => vec![
                messaging::MessageType::Normal as i32,
                messaging::MessageType::Fifo as i32,
                messaging::MessageType::Delay as i32,
                messaging::MessageType::Transaction as i32,
            ],
        };
        let topic_perm = self.store.topic_perm(topic);
        let (read_queue_nums, write_queue_nums) = self.store.topic_queue_nums(topic);
        let readable = topic_perm & 4 != 0;
        let writable = topic_perm & 2 != 0;
        // RouteActivity.genMessageQueueFromQueueData ordering:
        // read-only queues, write-only queues, read-write queues, then none.
        let (r, w, rw, n) = if readable && writable {
            let rw = read_queue_nums.min(write_queue_nums);
            (
                read_queue_nums - rw,
                write_queue_nums - rw,
                rw,
                0,
            )
        } else if writable {
            (0, write_queue_nums, 0, 0)
        } else if readable {
            (read_queue_nums, 0, 0, 0)
        } else {
            (0, 0, 0, read_queue_nums.max(write_queue_nums).max(1))
        };
        let mut queues = Vec::new();
        let mut id = 0;
        for (count, permission) in [
            (r, messaging::Permission::Read),
            (w, messaging::Permission::Write),
            (rw, messaging::Permission::ReadWrite),
            (n, messaging::Permission::None),
        ] {
            for _ in 0..count.max(0) {
                queues.push(messaging::MessageQueue {
                    topic: Some(messaging::Resource {
                        resource_namespace: String::new(),
                        name: topic.to_string(),
                    }),
                    id,
                    permission: permission as i32,
                    broker: Some(broker.clone()),
                    accept_message_types: accept_message_types.clone(),
                });
                id += 1;
            }
        }
        queues
    }
}

fn status_pull_frame(
    code: messaging::Code,
    message: impl Into<String>,
) -> messaging::PullMessageResponse {
    messaging::PullMessageResponse {
        content: Some(messaging::pull_message_response::Content::Status(
            grpc_status(code, message),
        )),
    }
}

impl MessagingSvc {
    #[allow(clippy::result_large_err)]
    fn authorize_group<T>(
        &self,
        request: &Request<T>,
        topic: &str,
        group: &str,
        action: &str,
    ) -> Result<(), Status> {
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        let Some(access_key) = request.extensions().get::<crate::grpc_auth::AccessKey>() else {
            return Err(Status::unauthenticated(
                "x-mq-authorization metadata is missing",
            ));
        };
        if auth.allows_group(&access_key.0, topic, group, action) {
            Ok(())
        } else {
            Err(Status::permission_denied(format!(
                "access key is not allowed to {action} group {group} on topic {topic}"
            )))
        }
    }

    #[allow(clippy::result_large_err)]
    fn authorize<T>(&self, request: &Request<T>, topic: &str, action: &str) -> Result<(), Status> {
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        let Some(access_key) = request.extensions().get::<crate::grpc_auth::AccessKey>() else {
            return Err(Status::unauthenticated(
                "x-mq-authorization metadata is missing",
            ));
        };
        if auth.allows(&access_key.0, topic, action) {
            Ok(())
        } else {
            Err(Status::permission_denied(format!(
                "access key is not allowed to {action} topic {topic}"
            )))
        }
    }
}

impl MessagingSvc {
    fn client_type_for(&self, client_id: &str) -> i32 {
        self.client_types
            .lock()
            .unwrap()
            .get(client_id)
            .copied()
            .or_else(|| {
                self.clients
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|entry| entry.client_id == client_id)
                    .map(|entry| entry.client_type)
            })
            .unwrap_or(0)
    }

    fn is_fifo(&self, group: &str) -> bool {
        is_fifo_group(&self.fifo_groups, group) || self.store.group_consume_orderly(group)
    }

    /// 5.5.1 LiteSubscriptionRegistryImpl.resetOffset for gRPC SyncLiteSubscription.
    fn reset_lite_offset(&self, group: &str, lmq_topic: &str, target: i64) {
        self.store.update_offset(group, lmq_topic, 0, target);
        self.invisible.lock().unwrap().retain(|entry| {
            !(entry.group == group && entry.topic == lmq_topic && entry.queue_id == 0)
        });
        self.acked.lock().unwrap().retain(|(g, topic, queue_id, _)| {
            !(g == group && topic == lmq_topic && *queue_id == 0)
        });
        self.delivery_attempts
            .lock()
            .unwrap()
            .retain(|(g, topic, queue_id, _), _| {
                !(g == group && topic == lmq_topic && *queue_id == 0)
            });
    }

    /// Move an over-attempted message to its group's DLQ topic and report
    /// whether the copy succeeded.
    fn write_dead_letter(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        mut message: StoredMessage,
    ) -> bool {
        message.properties.push_str(&format!(
            "REAL_TOPIC\u{1}{topic}\u{2}REAL_QUEUE_ID\u{1}{queue_id}\u{2}REAL_QUEUE_OFFSET\u{1}{offset}\u{2}"
        ));
        message.topic = format!("%DLQ%{group}");
        message.queue_id = 0;
        message.queue_offset = 0;
        message.physical_offset = 0;
        match self.store.append(message) {
            Ok(saved) => {
                tracing::info!(
                    group,
                    topic,
                    queue_id,
                    offset,
                    dlq_offset = saved.queue_offset,
                    "message moved to dead letter queue"
                );
                true
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    group,
                    topic,
                    queue_id,
                    offset,
                    "move message to dead letter queue failed"
                );
                false
            }
        }
    }

    /// Advance the contiguous commit while skipping acked offsets.
    fn advance_commit(&self, group: &str, topic: &str, queue_id: i32) {
        let committed = self.store.query_offset(group, topic, queue_id);
        let pending = {
            let invisible = self.invisible.lock().unwrap();
            invisible
                .iter()
                .filter(|item| {
                    item.group.as_str() == group
                        && item.topic.as_str() == topic
                        && item.queue_id == queue_id
                        && item.offset >= committed
                })
                .map(|item| item.offset)
                .min()
        };
        let mut target = committed;
        {
            let acked = self.acked.lock().unwrap();
            while acked.contains(&(group.to_string(), topic.to_string(), queue_id, target)) {
                target = target.saturating_add(1);
            }
        }
        if let Some(pending) = pending {
            target = target.min(pending);
        }
        if target > committed {
            self.store.update_offset(group, topic, queue_id, target);
            let mut acked = self.acked.lock().unwrap();
            acked.retain(|(g, t, q, o)| {
                !(g.as_str() == group
                    && t.as_str() == topic
                    && *q == queue_id
                    && *o < target)
            });
        }
    }

    fn mark_acked_and_advance(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        {
            // Atomic w.r.t. receive (which locks attempts, invisible, acked in
            // that order): a message cannot be between "not invisible" and "not
            // in acked" and be handed out twice.
            let mut invisible = self.invisible.lock().unwrap();
            let mut acked = self.acked.lock().unwrap();
            invisible.retain(|item| {
                !(item.group.as_str() == group
                    && item.topic.as_str() == topic
                    && item.queue_id == queue_id
                    && item.offset == offset)
            });
            acked.insert((group.to_string(), topic.to_string(), queue_id, offset));
        }
        self.advance_commit(group, topic, queue_id);
        self.delivery_attempts.lock().unwrap().remove(&(
            group.to_string(),
            topic.to_string(),
            queue_id,
            offset,
        ));
    }
}

#[tonic::async_trait]
impl MessagingService for MessagingSvc {
    type ReceiveMessageStream = ReceiveStream;
    type TelemetryStream =
        tokio_stream::wrappers::ReceiverStream<Result<messaging::TelemetryCommand, Status>>;
    type PullMessageStream =
        tokio_stream::Iter<std::vec::IntoIter<Result<messaging::PullMessageResponse, Status>>>;

    async fn send_message(
        &self,
        request: Request<messaging::SendMessageRequest>,
    ) -> Result<Response<messaging::SendMessageResponse>, Status> {
        tracing::debug!("grpc SendMessage");
        // GrpcMessagingApplication.validateContext requires a non-blank
        // x-mq-client-id and returns CLIENT_ID_REQUIRED (40017) in the response
        // Status. Keep an explicit test-only opt-out for legacy unit fixtures
        // that call the service without client metadata.
        if let Some(status) = client_id_required_status(&request) {
            return Ok(Response::new(messaging::SendMessageResponse {
                status: Some(status),
                entries: Vec::new(),
            }));
        }
        if self.auth.is_some() {
            for message in &request.get_ref().messages {
                let topic = message
                    .topic
                    .as_ref()
                    .map(|topic| topic.name.as_str())
                    .unwrap_or_default();
                if !topic.is_empty() {
                    self.authorize(&request, topic, "WRITE")?;
                }
            }
        }
        let messages = request.into_inner().messages;
        if messages.is_empty() {
            return Ok(Response::new(messaging::SendMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::MessageCorrupted,
                    "no message to send",
                )),
                entries: Vec::new(),
            }));
        }
        let first_topic = messages[0]
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        if !first_topic.is_empty()
            && messages[1..].iter().any(|message| {
                message
                    .topic
                    .as_ref()
                    .map(|topic| topic.name.as_str())
                    .unwrap_or_default()
                    != first_topic
            })
        {
            return Ok(Response::new(messaging::SendMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::MessageCorrupted,
                    "topic in message is not same",
                )),
                entries: Vec::new(),
            }));
        }
        // 5.5.1 SendMessageActivity validates every message before sending;
        // the first validation failure aborts the whole request with a
        // response-level Status and no entries.
        let validation_now = mq_common::now_ms();
        let default_system = messaging::SystemProperties::default();
        for message in &messages {
            let topic = message
                .topic
                .as_ref()
                .map(|topic| topic.name.as_str())
                .unwrap_or_default();
            if topic.is_empty() {
                return Ok(Response::new(messaging::SendMessageResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalTopic,
                        "topic is required",
                    )),
                    entries: Vec::new(),
                }));
            }
            if let Some(error) = grpc_validate_topic(topic) {
                return Ok(Response::new(messaging::SendMessageResponse {
                    status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                    entries: Vec::new(),
                }));
            }
            let system = message.system_properties.as_ref().unwrap_or(&default_system);
            if let Some((code, error)) = grpc_validate_send_message(
                &message.user_properties,
                system,
                message.body.len(),
                validation_now,
            ) {
                return Ok(Response::new(messaging::SendMessageResponse {
                    status: Some(grpc_status(code, error)),
                    entries: Vec::new(),
                }));
            }
            let message_type_name = grpc_send_message_type_name(system, validation_now);
            if !self.store.topic_accepts_message_type(topic, message_type_name) {
                return Ok(Response::new(messaging::SendMessageResponse {
                    status: Some(grpc_status(
                        messaging::Code::MessagePropertyConflictWithType,
                        format!(
                            "message type not match with topic message type, topic={topic} messageType={message_type_name}"
                        ),
                    )),
                    entries: Vec::new(),
                }));
            }
        }
        let mut entries = Vec::with_capacity(messages.len());
        let mut deferred_tx_sync = false;
        for message in messages {
            let messaging::Message {
                topic: topic_resource,
                system_properties,
                user_properties,
                body,
                ..
            } = message;
            let topic = topic_resource.map(|resource| resource.name).unwrap_or_default();
            let system = system_properties.unwrap_or_default();
            let now = mq_common::now_ms();
            let message_type_name = grpc_send_message_type_name(&system, now);
            let msg_id = if system.message_id.is_empty() {
                mq_protocol::message::new_msg_id()
            } else {
                system.message_id.clone()
            };
            let is_transaction = system.message_type == messaging::MessageType::Transaction as i32;
            let delay_due = if is_transaction {
                None
            } else {
                delay_due_ms(&system, now)
            };
            let mut properties = rocketmq_properties(&user_properties, &system, &msg_id);
            if is_transaction {
                properties.push_str("TRAN_MSG\u{1}true\u{2}");
            }
            if let Some(due) = delay_due {
                properties.push_str(&format!("TIMER_DELIVER_MS\u{1}{due}\u{2}"));
            }
            let queue_id = if message_type_name == "PRIORITY" {
                let (read_queue_nums, write_queue_nums) = self.store.topic_queue_nums(&topic);
                system
                    .priority
                    .unwrap_or(0)
                    .clamp(0, read_queue_nums.max(write_queue_nums).max(1) - 1)
            } else {
                system.queue_id.max(0)
            };
            let is_lite = message_type_name == "LITE";
            let stored = StoredMessage {
                msg_id,
                topic,
                queue_id,
                queue_offset: 0,
                physical_offset: 0,
                sys_flag: if system.body_encoding == messaging::Encoding::Gzip as i32 {
                    0x1
                } else {
                    0
                },
                flag: 0,
                born_timestamp: timestamp_ms(&system.born_timestamp, now),
                born_host: [127, 0, 0, 1],
                born_port: 0,
                store_timestamp: now,
                store_host: [127, 0, 0, 1],
                store_port: 0,
                reconsume_times: 0,
                prepared_transaction_offset: 0,
                body: bytes::Bytes::from(body),
                properties,
            };
            if let Some(due) = delay_due {
                let result_id = stored.msg_id.clone();
                self.store.schedule_delay(stored, due);
                entries.push(messaging::SendResultEntry {
                    status: Some(status_ok()),
                    message_id: result_id.clone(),
                    recall_handle: result_id,
                    ..Default::default()
                });
                continue;
            }
            // 5.5.1 broker multi-dispatches LITE messages to %LMQ%<lite>
            // alongside the bind topic, so normalize/lite consumers keep
            // independent LMQ offsets while normal consumers still read bind.
            let lite_shadow = if is_lite {
                system
                    .lite_topic
                    .as_deref()
                    .filter(|lite_topic| !lite_topic.is_empty())
                    .map(|lite_topic| {
                        // Build the LMQ shadow directly from the final stored
                        // fields. Avoid the former deep clone (whose topic was
                        // immediately overwritten), a separate bind-topic
                        // clone, format! temporary, and a properties realloc.
                        const BIND_PROPERTY: &str = "__LMQ_BIND_TOPIC";
                        let bind_topic = stored.topic.as_str();
                        let mut properties = String::with_capacity(
                            stored.properties.len()
                                + BIND_PROPERTY.len()
                                + bind_topic.len()
                                + 3,
                        );
                        properties.push_str(&stored.properties);
                        properties.push_str(BIND_PROPERTY);
                        properties.push('\u{1}');
                        properties.push_str(bind_topic);
                        properties.push('\u{2}');
                        StoredMessage {
                            msg_id: stored.msg_id.clone(),
                            topic: mq_lite::encode_lite_lmq_topic(bind_topic, lite_topic),
                            queue_id: 0,
                            queue_offset: 0,
                            physical_offset: 0,
                            sys_flag: stored.sys_flag,
                            flag: stored.flag,
                            born_timestamp: stored.born_timestamp,
                            born_host: stored.born_host,
                            born_port: stored.born_port,
                            store_timestamp: stored.store_timestamp,
                            store_host: stored.store_host,
                            store_port: stored.store_port,
                            reconsume_times: stored.reconsume_times,
                            prepared_transaction_offset: stored.prepared_transaction_offset,
                            body: stored.body.clone(),
                            properties,
                        }
                    })
            } else {
                None
            };
            let saved = if is_transaction {
                deferred_tx_sync = true;
                self.store.prepare_half_deferred(stored)
            } else if let Some(shadow) = lite_shadow {
                self.store.append_lite_pair(stored, shadow)
            } else {
                self.store.append(stored)
            };
            match saved {
                Ok(saved) => {
                    self.delivery_notify.notify_waiters();
                    entries.push(messaging::SendResultEntry {
                        status: Some(status_ok()),
                        transaction_id: if is_transaction {
                            saved.msg_id.clone()
                        } else {
                            String::new()
                        },
                        message_id: saved.msg_id,
                        offset: saved.queue_offset,
                        recall_handle: String::new(),
                    });
                }
                Err(err) => {
                    if deferred_tx_sync {
                        let _ = self.store.sync_half_log();
                    }
                    // 5.5.1 reports a broker send failure as the response-level
                    // Status only (no entries).
                    return Ok(Response::new(messaging::SendMessageResponse {
                        status: Some(grpc_status(
                            messaging::Code::InternalServerError,
                            err.to_string(),
                        )),
                        entries: Vec::new(),
                    }));
                }
            }
        }
        if deferred_tx_sync {
            if let Err(err) = self.store.sync_half_log() {
                return Ok(Response::new(messaging::SendMessageResponse {
                    status: Some(grpc_status(
                        messaging::Code::InternalServerError,
                        err.to_string(),
                    )),
                    entries: Vec::new(),
                }));
            }
        }
        Ok(Response::new(messaging::SendMessageResponse {
            status: Some(status_ok()),
            entries,
        }))
    }

    async fn receive_message(
        &self,
        request: Request<messaging::ReceiveMessageRequest>,
    ) -> Result<Response<Self::ReceiveMessageStream>, Status> {
        tracing::debug!("grpc ReceiveMessage");
        if let Some(status) = client_id_required_status(&request) {
            let frame = messaging::ReceiveMessageResponse {
                content: Some(messaging::receive_message_response::Content::Status(status)),
            };
            return Ok(Response::new(ReceiveStream::new(
                Arc::new(std::sync::Mutex::new(Vec::new())),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        if self.auth.is_some() {
            let topic = request
                .get_ref()
                .message_queue
                .as_ref()
                .and_then(|queue| queue.topic.as_ref())
                .map(|topic| topic.name.as_str())
                .unwrap_or_default();
            if !topic.is_empty() {
                self.authorize(&request, topic, "READ")?;
            }
            let group = request
                .get_ref()
                .group
                .as_ref()
                .map(|group| group.name.as_str())
                .unwrap_or_default();
            if !topic.is_empty() && !group.is_empty() {
                self.authorize_group(&request, topic, group, "READ")?;
            }
        }
        let client_id = request_client_id(&request);
        let client_version = request
            .metadata()
            .get("x-mq-client-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let deadline_budget = client_deadline_budget(request.metadata());
        let request = request.into_inner();
        let filter = request.filter_expression.clone();
        let group = request
            .group
            .as_ref()
            .map(|group| group.name.clone())
            .unwrap_or_default();
        let Some(queue) = request.message_queue else {
            let frame = status_frame(messaging::Code::BadRequest, "message_queue is required");
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        };
        let topic = queue
            .topic
            .as_ref()
            .map(|topic| topic.name.clone())
            .unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            let frame = status_frame(messaging::Code::BadRequest, "group and topic are required");
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        // 5.5.1 ReceiveMessageActivity computes pollingTime before validating
        // topic/group: long_polling_timeout if present, otherwise
        // timeRemaining - requestTimeout/2, clamped to [5s, 20s].
        let request_timeout_ms = self
            .client_request_timeouts
            .lock()
            .unwrap()
            .get(&client_id)
            .copied()
            .unwrap_or(3_000);
        let min_poll = 5_000u64;
        let max_poll = 20_000u64;
        let remaining_ms = deadline_budget.map(|budget| budget.as_millis() as u64);
        let mut polling_ms = match &request.long_polling_timeout {
            Some(duration) => proto_duration_ms(duration),
            None => remaining_ms
                .map(|remaining| remaining.saturating_sub(request_timeout_ms / 2))
                .unwrap_or_else(grpc_long_poll_ms),
        }
        .clamp(min_poll, max_poll);
        if let Some(remaining) = remaining_ms {
            if polling_ms > remaining {
                if remaining >= min_poll {
                    polling_ms = remaining;
                } else {
                    let frame = status_frame(
                        polling_error_code(client_version.as_deref()),
                        "The deadline time remaining is not enough for polling, please check network condition",
                    );
                    return Ok(Response::new(ReceiveStream::new(
                        Arc::clone(&self.invisible),
                        vec![Ok(frame)],
                        vec![None],
                    )));
                }
            }
        }
        let wait = if let Some(ms) = std::env::var("MQ_GRPC_LONG_POLL_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
        {
            let hold = std::time::Duration::from_millis(ms);
            match deadline_budget {
                Some(budget) => hold
                    .min(budget.saturating_sub(std::time::Duration::from_millis(200)))
                    .max(std::time::Duration::from_millis(50)),
                None => hold,
            }
        } else {
            std::time::Duration::from_millis(polling_ms)
        };
        if let Some(error) = grpc_validate_topic(&topic) {
            let frame = status_frame(messaging::Code::IllegalTopic, error);
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        if let Some(error) = grpc_validate_group(&group) {
            let frame = status_frame(messaging::Code::IllegalConsumerGroup, error);
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        if !self.store.group_consume_enabled(&group) {
            let frame = status_frame(
                messaging::Code::InternalServerError,
                format!("subscription group no permission, {group}"),
            );
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        let client_type = self.client_type_for(&client_id);
        let lite_consumer = client_type == messaging::ClientType::LitePushConsumer as i32
            || client_type == messaging::ClientType::LiteSimpleConsumer as i32;
        // 5.5.1 Lite consumers POP from each subscribed %LMQ%<lite> queue with
        // an independent group offset; normal consumers POP the bind topic.
        let receive_targets: Vec<(String, i32)> = if lite_consumer {
            let subscriptions = self.store.lite_subscriptions(&group, &topic);
            if subscriptions.iter().any(|lite| lite == "*") {
                self.store
                    .topic_names()
                    .into_iter()
                    .filter(|name| {
                        mq_lite::split_lite_lmq_topic(name)
                            .is_some_and(|(parent, _)| parent == topic)
                    })
                    .map(|name| (name, 0))
                    .collect()
            } else {
                subscriptions
                    .into_iter()
                    .map(|lite| (mq_lite::encode_lite_lmq_topic(&topic, &lite), 0))
                    .collect()
            }
        } else {
            (0..self.store.topic_queue_nums(&topic).0.max(1))
                .map(|queue_id| (topic.clone(), queue_id))
                .collect()
        };
        let invisible_for = if request.auto_renew {
            60_000
        } else {
            if let Some(error) = grpc_validate_receive_invisible(&request.invisible_duration) {
                let frame = status_frame(messaging::Code::IllegalInvisibleTime, error);
                return Ok(Response::new(ReceiveStream::new(
                    Arc::clone(&self.invisible),
                    vec![Ok(frame)],
                    vec![None],
                )));
            }
            duration_ms(&request.invisible_duration, 0)
        };
        if let Some(error) = grpc_validate_filter(filter.as_ref()) {
            let frame = status_frame(messaging::Code::IllegalFilterExpression, error);
            return Ok(Response::new(ReceiveStream::new(
                Arc::clone(&self.invisible),
                vec![Ok(frame)],
                vec![None],
            )));
        }
        let batch = request.batch_size.clamp(1, 32) as usize;
        let fifo_consumer = self.is_fifo(&group);
        let deadline = std::time::Instant::now() + wait;
        let mut delivered = Vec::new();
        let mut leases: Vec<Option<InvisibleEntry>> = Vec::new();
        let mut dlq_pending: Vec<(String, i32, StoredMessage)> = Vec::new();
        let max_attempts = grpc_consumer_max_attempts();
        // RocketMQ 5.5.1 proxy ReceiveMessage uses POP with
        // ReceiveMessageQueueSelector(brokerName): it pops across all queues of
        // the topic on the broker, not only the request's messageQueue.id.
        loop {
            let now = std::time::Instant::now();
            {
                // Lock order: attempts -> invisible -> acked (also used by ack).
                let attempts = self.delivery_attempts.lock().unwrap();
                let mut invisible = self.invisible.lock().unwrap();
                invisible.retain(|entry| entry.visible_at > now);
                let mut acked = self.acked.lock().unwrap();
                for (read_topic, queue_id) in &receive_targets {
                    let queue_id = *queue_id;
                    if delivered.len() >= batch {
                        break;
                    }
                    let offset = self.store.query_offset(&group, read_topic, queue_id);
                    let blocked: std::collections::HashSet<i64> = invisible
                        .iter()
                        .filter(|entry| {
                            entry.group == group
                                && entry.topic == *read_topic
                                && entry.queue_id == queue_id
                        })
                        .map(|entry| entry.offset)
                        .collect();
                    let (messages, _, _) = self
                        .store
                        .read(read_topic, queue_id, offset, (batch * 2).min(64))
                        .map_err(|err| Status::internal(err.to_string()))?;
                    for message in messages {
                        if delivered.len() >= batch {
                            break;
                        }
                        if !matches_grpc_filter(filter.as_ref(), &message.properties) {
                            continue;
                        }
                        let key = (
                            group.clone(),
                            read_topic.clone(),
                            queue_id,
                            message.queue_offset,
                        );
                        if acked.contains(&key) {
                            continue;
                        }
                        if blocked.contains(&message.queue_offset) {
                            if fifo_consumer {
                                // FIFO consumes the queue in offset order: never
                                // hand out a later message while the head is
                                // still in flight.
                                break;
                            }
                            continue;
                        }
                        if attempts.get(&key).copied().unwrap_or(0) >= max_attempts {
                            // 5.5.1 PopMessageResultFilterImpl: TO_DLQ.
                            acked.insert(key);
                            dlq_pending.push((read_topic.clone(), queue_id, message));
                            continue;
                        }
                        let lease = InvisibleEntry {
                            group: group.clone(),
                            topic: read_topic.clone(),
                            queue_id,
                            offset: message.queue_offset,
                            visible_at: now + std::time::Duration::from_millis(invisible_for),
                        };
                        invisible.push(lease.clone());
                        leases.push(Some(lease));
                        delivered.push(message);
                    }
                }
            }
            for (read_topic, queue_id, message) in dlq_pending.drain(..) {
                let offset = message.queue_offset;
                if self.write_dead_letter(&group, &topic, queue_id, offset, message) {
                    self.delivery_attempts.lock().unwrap().remove(&(
                        group.clone(),
                        read_topic.clone(),
                        queue_id,
                        offset,
                    ));
                    self.advance_commit(&group, &read_topic, queue_id);
                } else {
                    self.acked.lock().unwrap().remove(&(
                        group.clone(),
                        read_topic.clone(),
                        queue_id,
                        offset,
                    ));
                }
            }
            if !delivered.is_empty() || std::time::Instant::now() >= deadline {
                break;
            }
            // Wake as soon as an append happens, but also re-check at a short
            // interval: delayed messages are appended by a background task that
            // does not notify this stream.
            let notified = self.delivery_notify.notified();
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            let slice = remaining.min(std::time::Duration::from_millis(100));
            let _ = tokio::time::timeout(slice, notified).await;
        }
        let mut attempts = self.delivery_attempts.lock().unwrap();
        let mut frames: Vec<Result<messaging::ReceiveMessageResponse, Status>> =
            Vec::with_capacity(delivered.len() + 1);
        let mut lease_frames: Vec<Option<InvisibleEntry>> = Vec::with_capacity(delivered.len() + 1);
        let mut lease_iter = leases.into_iter();
        for message in delivered {
            let key = (
                group.clone(),
                message.topic.clone(),
                message.queue_id,
                message.queue_offset,
            );
            let attempt = attempts.entry(key).or_insert(0);
            *attempt += 1;
            let attempt = *attempt;
            frames.push(Ok(messaging::ReceiveMessageResponse {
                content: Some(messaging::receive_message_response::Content::Message(
                    message_to_proto(&group, message, attempt),
                )),
            }));
            lease_frames.push(lease_iter.next().flatten());
        }
        // The 5.x client keeps the last Status frame of the stream and fails with
        // "status was not set by server" when there is none, so always terminate
        // the batch with an explicit status.
        frames.push(Ok(status_frame(messaging::Code::Ok, "")));
        lease_frames.push(None);
        Ok(Response::new(ReceiveStream::new(
            Arc::clone(&self.invisible),
            frames,
            lease_frames,
        )))
    }

    async fn ack_message(
        &self,
        request: Request<messaging::AckMessageRequest>,
    ) -> Result<Response<messaging::AckMessageResponse>, Status> {
        tracing::debug!("grpc AckMessage");
        require_client_id!(request, messaging::AckMessageResponse);
        if self.auth.is_some() {
            let topic = request
                .get_ref()
                .topic
                .as_ref()
                .map(|topic| topic.name.as_str())
                .unwrap_or_default();
            if !topic.is_empty() {
                self.authorize(&request, topic, "READ")?;
            }
            for entry in &request.get_ref().entries {
                if let Some((group, entry_topic, _, _)) = decode_receipt(&entry.receipt_handle) {
                    self.authorize_group(&request, &entry_topic, &group, "READ")?;
                }
            }
        }
        let request = request.into_inner();
        let ack_topic = request
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        let ack_group = request
            .group
            .as_ref()
            .map(|group| group.name.as_str())
            .unwrap_or_default();
        if let Some(error) = grpc_validate_topic(ack_topic) {
            return Ok(Response::new(messaging::AckMessageResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                entries: Vec::new(),
            }));
        }
        if let Some(error) = grpc_validate_group(ack_group) {
            return Ok(Response::new(messaging::AckMessageResponse {
                status: Some(grpc_status(messaging::Code::IllegalConsumerGroup, error)),
                entries: Vec::new(),
            }));
        }
        let mut entries = Vec::with_capacity(request.entries.len());
        for entry in request.entries {
            match decode_receipt(&entry.receipt_handle) {
                Some((group, topic, queue_id, offset)) => {
                    // Duplicate deliveries re-register an invisible lease for an
                    // offset the client already handled, which can pin the commit
                    // position forever (the client never acks the copy again).
                    // An offset with more than one delivery attempt below the one
                    // being acked is therefore released here.
                    {
                        let attempts = self.delivery_attempts.lock().unwrap();
                        let stale: Vec<i64> = self
                            .invisible
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|item| {
                                item.group == group
                                    && item.topic == topic
                                    && item.queue_id == queue_id
                                    && item.offset < offset
                                    && attempts
                                        .get(&(group.clone(), topic.clone(), queue_id, item.offset))
                                        .copied()
                                        .unwrap_or(0)
                                        >= 2
                            })
                            .map(|item| item.offset)
                            .collect();
                        if !stale.is_empty() {
                            self.invisible
                                .lock()
                                .unwrap()
                                .retain(|item| !stale.contains(&item.offset));
                        }
                    }
                    self.mark_acked_and_advance(&group, &topic, queue_id, offset);
                    entries.push(messaging::AckMessageResultEntry {
                        message_id: entry.message_id,
                        receipt_handle: entry.receipt_handle,
                        status: Some(status_ok()),
                    });
                }
                None => entries.push(messaging::AckMessageResultEntry {
                    message_id: entry.message_id,
                    receipt_handle: entry.receipt_handle,
                    status: Some(grpc_status(
                        messaging::Code::InvalidReceiptHandle,
                        "invalid receipt handle",
                    )),
                }),
            }
        }
        // 5.5.1 AckMessageActivity.setAckResponseStatus: top-level status is
        // MULTIPLE_RESULTS when entry codes differ, otherwise the single code;
        // an empty result list is INTERNAL_SERVER_ERROR.
        let mut codes = std::collections::BTreeSet::new();
        for entry in &entries {
            if let Some(status) = &entry.status {
                codes.insert(status.code);
            }
        }
        let status = if codes.is_empty() {
            grpc_status(
                messaging::Code::InternalServerError,
                "ack message result is empty",
            )
        } else if codes.len() > 1 {
            grpc_status(messaging::Code::MultipleResults, "MULTIPLE_RESULTS")
        } else {
            let code = *codes.iter().next().unwrap();
            let name = if code == messaging::Code::Ok as i32 {
                "OK"
            } else if code == messaging::Code::InvalidReceiptHandle as i32 {
                "INVALID_RECEIPT_HANDLE"
            } else {
                "INTERNAL_SERVER_ERROR"
            };
            grpc_status(
                messaging::Code::try_from(code).unwrap_or(messaging::Code::InternalServerError),
                name,
            )
        };
        Ok(Response::new(messaging::AckMessageResponse {
            status: Some(status),
            entries,
        }))
    }

    async fn forward_message_to_dead_letter_queue(
        &self,
        request: Request<messaging::ForwardMessageToDeadLetterQueueRequest>,
    ) -> Result<Response<messaging::ForwardMessageToDeadLetterQueueResponse>, Status> {
        require_client_id!(request, messaging::ForwardMessageToDeadLetterQueueResponse);
        let request = request.into_inner();
        let request_group = request
            .group
            .as_ref()
            .map(|group| group.name.as_str())
            .unwrap_or_default();
        let request_topic = request
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        if let Some(error) = grpc_validate_topic(request_topic) {
            return Ok(Response::new(
                messaging::ForwardMessageToDeadLetterQueueResponse {
                    status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                },
            ));
        }
        if let Some(error) = grpc_validate_group(request_group) {
            return Ok(Response::new(
                messaging::ForwardMessageToDeadLetterQueueResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalConsumerGroup,
                        error,
                    )),
                },
            ));
        }
        let Some((_handle_group, _handle_topic, queue_id, offset)) =
            decode_receipt(&request.receipt_handle)
        else {
            return Ok(Response::new(
                messaging::ForwardMessageToDeadLetterQueueResponse {
                    status: Some(grpc_status(
                        messaging::Code::BadRequest,
                        "invalid receipt handle",
                    )),
                },
            ));
        };
        let group = request_group.to_string();
        let topic = request_topic.to_string();
        let (messages, _, _) = match self.store.read(&topic, queue_id, offset, 1) {
            Ok(result) => result,
            Err(err) => {
                return Ok(Response::new(
                    messaging::ForwardMessageToDeadLetterQueueResponse {
                        status: Some(grpc_status(
                            messaging::Code::InternalServerError,
                            err.to_string(),
                        )),
                    },
                ));
            }
        };
        let Some(mut message) = messages
            .into_iter()
            .find(|message| message.queue_offset == offset)
        else {
            return Ok(Response::new(
                messaging::ForwardMessageToDeadLetterQueueResponse {
                    status: Some(grpc_status(
                        messaging::Code::NotFound,
                        "message not found at the receipt handle offset",
                    )),
                },
            ));
        };
        let dlq_topic = format!("%DLQ%{group}");
        message.properties.push_str(&format!(
            "REAL_TOPIC\u{1}{topic}\u{2}REAL_QUEUE_ID\u{1}{queue_id}\u{2}REAL_QUEUE_OFFSET\u{1}{offset}\u{2}"
        ));
        message.topic = dlq_topic;
        message.queue_id = 0;
        message.queue_offset = 0;
        message.physical_offset = 0;
        let saved = match self.store.append(message) {
            Ok(saved) => saved,
            Err(err) => {
                return Ok(Response::new(
                    messaging::ForwardMessageToDeadLetterQueueResponse {
                        status: Some(grpc_status(
                            messaging::Code::InternalServerError,
                            err.to_string(),
                        )),
                    },
                ));
            }
        };
        tracing::info!(
            group,
            topic,
            dlq_offset = saved.queue_offset,
            "message forwarded to dead letter queue"
        );
        self.invisible.lock().unwrap().retain(|entry| {
            !(entry.group == group
                && entry.topic == topic
                && entry.queue_id == queue_id
                && entry.offset == offset)
        });
        let committed = self.store.query_offset(&group, &topic, queue_id);
        if offset >= committed {
            self.store
                .update_offset(&group, &topic, queue_id, offset.saturating_add(1));
        }
        Ok(Response::new(
            messaging::ForwardMessageToDeadLetterQueueResponse {
                status: Some(status_ok()),
            },
        ))
    }

    async fn get_offset(
        &self,
        request: Request<messaging::GetOffsetRequest>,
    ) -> Result<Response<messaging::GetOffsetResponse>, Status> {
        require_client_id!(request, messaging::GetOffsetResponse);
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let Some(queue) = request.message_queue else {
            return Ok(Response::new(messaging::GetOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "message_queue is required",
                )),
                offset: -1,
            }));
        };
        let topic = queue.topic.map(|topic| topic.name).unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            return Ok(Response::new(messaging::GetOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group and topic are required",
                )),
                offset: -1,
            }));
        }
        Ok(Response::new(messaging::GetOffsetResponse {
            status: Some(status_ok()),
            offset: self.store.query_offset(&group, &topic, queue.id),
        }))
    }

    async fn update_offset(
        &self,
        request: Request<messaging::UpdateOffsetRequest>,
    ) -> Result<Response<messaging::UpdateOffsetResponse>, Status> {
        require_client_id!(request, messaging::UpdateOffsetResponse);
        if self.auth.is_some() {
            let group = request
                .get_ref()
                .group
                .as_ref()
                .map(|group| group.name.as_str())
                .unwrap_or_default();
            let topic = request
                .get_ref()
                .message_queue
                .as_ref()
                .and_then(|queue| queue.topic.as_ref())
                .map(|topic| topic.name.as_str())
                .unwrap_or_default();
            if !group.is_empty() && !topic.is_empty() {
                self.authorize_group(&request, topic, group, "WRITE")?;
            }
        }
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let Some(queue) = request.message_queue else {
            return Ok(Response::new(messaging::UpdateOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "message_queue is required",
                )),
            }));
        };
        let topic = queue.topic.map(|topic| topic.name).unwrap_or_default();
        if group.is_empty() || topic.is_empty() || request.offset < 0 {
            return Ok(Response::new(messaging::UpdateOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group, topic and a non-negative offset are required",
                )),
            }));
        }
        self.store
            .update_offset(&group, &topic, queue.id, request.offset);
        Ok(Response::new(messaging::UpdateOffsetResponse {
            status: Some(status_ok()),
        }))
    }

    async fn query_offset(
        &self,
        request: Request<messaging::QueryOffsetRequest>,
    ) -> Result<Response<messaging::QueryOffsetResponse>, Status> {
        require_client_id!(request, messaging::QueryOffsetResponse);
        let request = request.into_inner();
        let Some(queue) = request.message_queue else {
            return Ok(Response::new(messaging::QueryOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "message_queue is required",
                )),
                offset: -1,
            }));
        };
        let topic = queue.topic.map(|topic| topic.name).unwrap_or_default();
        if topic.is_empty() {
            return Ok(Response::new(messaging::QueryOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::IllegalTopic,
                    "topic is required",
                )),
                offset: -1,
            }));
        }
        let policy = request.query_offset_policy;
        let offset = if policy == messaging::QueryOffsetPolicy::Beginning as i32 {
            self.store.min_offset(&topic, queue.id)
        } else if policy == messaging::QueryOffsetPolicy::End as i32 {
            self.store.max_offset(&topic, queue.id)
        } else if policy == messaging::QueryOffsetPolicy::Timestamp as i32 {
            let timestamp = timestamp_ms(&request.timestamp, mq_common::now_ms());
            self.store.offset_by_timestamp(&topic, queue.id, timestamp)
        } else {
            return Ok(Response::new(messaging::QueryOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "query_offset_policy is required",
                )),
                offset: -1,
            }));
        };
        Ok(Response::new(messaging::QueryOffsetResponse {
            status: Some(status_ok()),
            offset,
        }))
    }

    async fn pull_message(
        &self,
        request: Request<messaging::PullMessageRequest>,
    ) -> Result<Response<Self::PullMessageStream>, Status> {
        if let Some(status) = client_id_required_status(&request) {
            let frame = messaging::PullMessageResponse {
                content: Some(messaging::pull_message_response::Content::Status(status)),
            };
            return Ok(Response::new(tokio_stream::iter(vec![Ok(frame)])));
        }
        if self.auth.is_some() {
            let topic = request
                .get_ref()
                .message_queue
                .as_ref()
                .and_then(|queue| queue.topic.as_ref())
                .map(|topic| topic.name.as_str())
                .unwrap_or_default();
            if !topic.is_empty() {
                self.authorize(&request, topic, "READ")?;
            }
        }
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let Some(queue) = request.message_queue else {
            let frame = status_pull_frame(messaging::Code::BadRequest, "message_queue is required");
            return Ok(Response::new(tokio_stream::iter(vec![Ok(frame)])));
        };
        let topic = queue.topic.map(|topic| topic.name).unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            let frame =
                status_pull_frame(messaging::Code::BadRequest, "group and topic are required");
            return Ok(Response::new(tokio_stream::iter(vec![Ok(frame)])));
        }
        let batch = request.batch_size.clamp(1, 32) as usize;
        let (messages, start, _) = self
            .store
            .read(&topic, queue.id, request.offset.max(0), batch)
            .map_err(|err| Status::internal(err.to_string()))?;
        // store.read returns the offset it actually started at (which can be
        // ahead of the requested one after retention); the next pull position
        // is that start plus the number of delivered messages.
        let next = start + messages.len() as i64;
        let mut frames: Vec<Result<messaging::PullMessageResponse, Status>> = Vec::new();
        for message in messages {
            frames.push(Ok(messaging::PullMessageResponse {
                content: Some(messaging::pull_message_response::Content::Message(
                    message_to_proto(&group, message, 1),
                )),
            }));
        }
        frames.push(Ok(messaging::PullMessageResponse {
            content: Some(messaging::pull_message_response::Content::NextOffset(next)),
        }));
        Ok(Response::new(tokio_stream::iter(frames)))
    }

    async fn recall_message(
        &self,
        request: Request<messaging::RecallMessageRequest>,
    ) -> Result<Response<messaging::RecallMessageResponse>, Status> {
        require_client_id!(request, messaging::RecallMessageResponse);
        let request = request.into_inner();
        let topic = request
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        if let Some(error) = grpc_validate_topic(topic) {
            return Ok(Response::new(messaging::RecallMessageResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                message_id: String::new(),
            }));
        }
        if request.recall_handle.is_empty() {
            return Ok(Response::new(messaging::RecallMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "recall_handle is required",
                )),
                message_id: String::new(),
            }));
        }
        match self.store.cancel_delay(&request.recall_handle) {
            Some(message) => Ok(Response::new(messaging::RecallMessageResponse {
                status: Some(status_ok()),
                message_id: message.msg_id,
            })),
            None => Ok(Response::new(messaging::RecallMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::NotFound,
                    "recall handle not found or the message was already delivered",
                )),
                message_id: String::new(),
            })),
        }
    }

    async fn sync_lite_subscription(
        &self,
        request: Request<messaging::SyncLiteSubscriptionRequest>,
    ) -> Result<Response<messaging::SyncLiteSubscriptionResponse>, Status> {
        require_client_id!(request, messaging::SyncLiteSubscriptionResponse);
        let client_id = request_client_id(&request);
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let bind_topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        if let Some(error) = grpc_validate_topic(&bind_topic) {
            return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
            }));
        }
        if let Some(error) = grpc_validate_group(&group) {
            return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                status: Some(grpc_status(messaging::Code::IllegalConsumerGroup, error)),
            }));
        }
        // 5.5.1 ClientProcessor.validateLiteBindTopic: a configured lite group
        // may only sync subscriptions for its bound topic.
        if let Some(expected) = self.store.group_attribute(&group, "lite.bind.topic") {
            if !expected.is_empty() && expected != bind_topic {
                return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalTopic,
                        format!(
                            "lite group {group} is expected to bind topic {expected}, but actual is {bind_topic}"
                        ),
                    )),
                }));
            }
        }
        // 5.5.1 ClientProcessor.validateLiteSubscriptionQuota: the request's
        // lite topic set may exceed the group quota by at most 300.
        let group_quota = std::env::var("MQ_LITE_CLIENT_QUOTA")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|quota| *quota > 0)
            .unwrap_or(2000);
        if !request.lite_topic_set.is_empty()
            && request.lite_topic_set.len() > group_quota + 300
        {
            return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                status: Some(grpc_status(
                    messaging::Code::LiteSubscriptionQuotaExceeded,
                    format!("lite subscription quota exceeded: {group_quota}"),
                )),
            }));
        }
        // 5.5.1 LiteSubscriptionCtlProcessor.checkConsumeEnable.
        if !self.store.group_consume_enabled(&group) {
            return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                status: Some(grpc_status(
                    messaging::Code::InternalServerError,
                    "Consumer group is not allowed to consume.",
                )),
            }));
        }
        let action = match request.action {
            value if value == messaging::LiteSubscriptionAction::PartialRemove as i32 => {
                "PARTIAL_REMOVE"
            }
            value if value == messaging::LiteSubscriptionAction::CompleteAdd as i32 => {
                "COMPLETE_ADD"
            }
            value if value == messaging::LiteSubscriptionAction::CompleteRemove as i32 => {
                "COMPLETE_REMOVE"
            }
            _ => "PARTIAL_ADD",
        };
        if action == "PARTIAL_ADD" {
            for lite in &request.lite_topic_set {
                if let Some(error) = grpc_validate_lite_topic(lite) {
                    return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                        status: Some(grpc_status(
                            messaging::Code::IllegalLiteTopic,
                            error,
                        )),
                    }));
                }
            }
        }
        // 5.5.1 LiteSubscriptionRegistryImpl.addPartialSubscription checks the
        // broker-wide active reference count before adding.
        if action == "PARTIAL_ADD" {
            let max_subscriptions = std::env::var("MQ_LITE_MAX_SUBSCRIPTIONS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|limit| *limit > 0)
                .unwrap_or(100_000);
            if self.store.lite_subscription_count() >= max_subscriptions {
                return Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
                    status: Some(grpc_status(
                        messaging::Code::LiteSubscriptionQuotaExceeded,
                        format!("lite subscription quota exceeded {max_subscriptions}"),
                    )),
                }));
            }
        }
        let lite_topic_set = request.lite_topic_set.clone();
        let offset_option = request.offset_option;
        let bound = self.store.sync_lite_subscription_for_client(
            &client_id,
            &group,
            &bind_topic,
            action,
            &lite_topic_set,
        );
        if action == "PARTIAL_ADD" {
            if let Some(option) = offset_option {
                for lite in &lite_topic_set {
                    let lmq = mq_lite::encode_lite_lmq_topic(&bind_topic, lite);
                    let current = self.store.query_offset(&group, &lmq, 0);
                    let target = match &option.offset_type {
                        Some(messaging::offset_option::OffsetType::Policy(policy)) => {
                            if *policy == messaging::offset_option::Policy::Min as i32 {
                                Some(0)
                            } else if *policy == messaging::offset_option::Policy::Max as i32 {
                                Some(self.store.max_offset(&lmq, 0))
                            } else {
                                None
                            }
                        }
                        Some(messaging::offset_option::OffsetType::Offset(offset)) => {
                            Some((*offset).max(0))
                        }
                        Some(messaging::offset_option::OffsetType::TailN(tail)) => {
                            Some((current - *tail).max(0))
                        }
                        Some(messaging::offset_option::OffsetType::Timestamp(_)) | None => None,
                    };
                    if let Some(target) = target {
                        if target != current {
                            self.reset_lite_offset(&group, &lmq, target);
                        }
                    }
                }
            }
        }
        tracing::info!(
            group,
            bind_topic,
            action,
            bound,
            "lite subscription synchronized"
        );
        Ok(Response::new(messaging::SyncLiteSubscriptionResponse {
            status: Some(status_ok()),
        }))
    }

    async fn query_route(
        &self,
        request: Request<messaging::QueryRouteRequest>,
    ) -> Result<Response<messaging::QueryRouteResponse>, Status> {
        tracing::debug!("grpc QueryRoute");
        if let Some(status) = client_id_required_status(&request) {
            return Ok(Response::new(messaging::QueryRouteResponse {
                status: Some(status),
                message_queues: Vec::new(),
            }));
        }
        let topic = request
            .into_inner()
            .topic
            .map(|topic| topic.name)
            .unwrap_or_default();
        if topic.is_empty() {
            return Ok(Response::new(messaging::QueryRouteResponse {
                status: Some(grpc_status(
                    messaging::Code::IllegalTopic,
                    "topic is required",
                )),
                message_queues: Vec::new(),
            }));
        }
        if let Some(error) = grpc_validate_topic(&topic) {
            return Ok(Response::new(messaging::QueryRouteResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                message_queues: Vec::new(),
            }));
        }
        let queues = self.queues_of(&topic);
        if let Some(queue) = queues.first() {
            if let Some(broker) = &queue.broker {
                if let Some(endpoints) = &broker.endpoints {
                    if let Some(address) = endpoints.addresses.first() {
                        tracing::debug!(
                            topic = %topic,
                            queues = queues.len(),
                            host = %address.host,
                            port = address.port,
                            broker = %broker.name,
                            "grpc QueryRoute response"
                        );
                    }
                }
            }
        }
        Ok(Response::new(messaging::QueryRouteResponse {
            status: Some(status_ok()),
            message_queues: queues,
        }))
    }

    async fn query_assignment(
        &self,
        request: Request<messaging::QueryAssignmentRequest>,
    ) -> Result<Response<messaging::QueryAssignmentResponse>, Status> {
        tracing::debug!("grpc QueryAssignment");
        if let Some(status) = client_id_required_status(&request) {
            return Ok(Response::new(messaging::QueryAssignmentResponse {
                status: Some(status),
                assignments: Vec::new(),
            }));
        }
        let client_id = request_client_id(&request);
        let request = request.into_inner();
        let topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        if topic.is_empty() || group.is_empty() {
            return Ok(Response::new(messaging::QueryAssignmentResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "topic and group are required",
                )),
                assignments: Vec::new(),
            }));
        }
        if let Some(error) = grpc_validate_topic(&topic) {
            return Ok(Response::new(messaging::QueryAssignmentResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                assignments: Vec::new(),
            }));
        }
        if let Some(error) = grpc_validate_group(&group) {
            return Ok(Response::new(messaging::QueryAssignmentResponse {
                status: Some(grpc_status(messaging::Code::IllegalConsumerGroup, error)),
                assignments: Vec::new(),
            }));
        }
        // 5.5.1 RouteActivity.queryAssignment: FIFO groups (non-lite) receive
        // every queue; other consumers receive one POP-mode assignment with
        // queue id -1 per broker.
        let client_type = self.client_type_for(&client_id);
        let is_lite = client_type == messaging::ClientType::LitePushConsumer as i32
            || client_type == messaging::ClientType::LiteSimpleConsumer as i32
            || !self.store.lite_subscriptions(&group, &topic).is_empty();
        let is_fifo = self.is_fifo(&group);
        let mut queues = self.queues_of(&topic);
        let assignments = if is_fifo && !is_lite {
            queues
                .into_iter()
                .map(|message_queue| messaging::Assignment {
                    message_queue: Some(message_queue),
                })
                .collect()
        } else {
            let mut queue = queues.remove(0);
            queue.id = -1;
            vec![messaging::Assignment {
                message_queue: Some(queue),
            }]
        };
        Ok(Response::new(messaging::QueryAssignmentResponse {
            status: Some(status_ok()),
            assignments,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<messaging::HeartbeatRequest>,
    ) -> Result<Response<messaging::HeartbeatResponse>, Status> {
        tracing::debug!("grpc Heartbeat");
        require_client_id!(request, messaging::HeartbeatResponse);
        // 5.x clients must be able to keep alive even before their group is
        // known; register-on-first-heartbeat semantics come with QueryAssignment.
        let client_id = request
            .metadata()
            .get("x-mq-client-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| {
                request
                    .remote_addr()
                    .map(|addr| addr.to_string())
                    .unwrap_or_else(|| "unknown".to_string())
            });
        let egress_ip = request
            .remote_addr()
            .map(|addr| addr.ip().to_string())
            .unwrap_or_default();
        let remote_addr = request
            .remote_addr()
            .map(|addr| addr.to_string())
            .unwrap_or_default();
        let request = request.into_inner();
        let settings = self
            .client_settings
            .lock()
            .unwrap()
            .get(&client_id)
            .cloned();
        let Some(settings) = settings else {
            return Ok(Response::new(messaging::HeartbeatResponse {
                status: Some(grpc_status(
                    messaging::Code::UnrecognizedClientType,
                    "cannot find client settings for this client",
                )),
            }));
        };
        // 5.5.1 ClientActivity.heartbeat switches on the Telemetry Settings
        // clientType rather than the request field.
        let client_type = settings.client_type.unwrap_or(0);
        let group = request
            .group
            .as_ref()
            .map(|group| group.name.clone())
            .unwrap_or_default();
        let is_consumer = client_type == messaging::ClientType::PushConsumer as i32
            || client_type == messaging::ClientType::SimpleConsumer as i32
            || client_type == messaging::ClientType::LitePushConsumer as i32
            || client_type == messaging::ClientType::LiteSimpleConsumer as i32;
        if !is_consumer && client_type != messaging::ClientType::Producer as i32 {
            return Ok(Response::new(messaging::HeartbeatResponse {
                status: Some(grpc_status(
                    messaging::Code::UnrecognizedClientType,
                    client_type_name(client_type),
                )),
            }));
        }
        if is_consumer {
            if let Some(error) = grpc_validate_group(&group) {
                return Ok(Response::new(messaging::HeartbeatResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalConsumerGroup,
                        error,
                    )),
                }));
            }
        } else if client_type == messaging::ClientType::Producer as i32 {
            // 5.5.1 registerProducer uses the topic name as the producer group.
            if let Some(messaging::settings::PubSub::Publishing(publishing)) =
                settings.pub_sub.as_ref()
            {
                for topic in &publishing.topics {
                    if !topic.name.is_empty() {
                        self.store
                            .register_producer(&topic.name, &client_id, &remote_addr);
                    }
                }
            }
        }
        self.client_types
            .lock()
            .unwrap()
            .insert(client_id.clone(), client_type);
        prune_clients(&self.clients);
        {
            let mut clients = self.clients.lock().unwrap();
            if let Some(entry) = clients
                .iter_mut()
                .find(|entry| entry.client_id == client_id)
            {
                entry.group = group;
                entry.client_type = client_type;
                entry.egress_ip = egress_ip;
                entry.last_seen_ms = mq_common::now_ms();
            } else {
                clients.push(ClientEntry {
                    client_id,
                    group,
                    client_type,
                    egress_ip,
                    last_seen_ms: mq_common::now_ms(),
                });
            }
        }
        Ok(Response::new(messaging::HeartbeatResponse {
            status: Some(status_ok()),
        }))
    }

    async fn change_invisible_duration(
        &self,
        request: Request<messaging::ChangeInvisibleDurationRequest>,
    ) -> Result<Response<messaging::ChangeInvisibleDurationResponse>, Status> {
        require_client_id!(request, messaging::ChangeInvisibleDurationResponse);
        let request = request.into_inner();
        let request_topic = request
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        let request_group = request
            .group
            .as_ref()
            .map(|group| group.name.as_str())
            .unwrap_or_default();
        if let Some(error) = grpc_validate_topic(request_topic) {
            return Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
                status: Some(grpc_status(messaging::Code::IllegalTopic, error)),
                receipt_handle: request.receipt_handle,
            }));
        }
        if let Some(error) = grpc_validate_group(request_group) {
            return Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
                status: Some(grpc_status(messaging::Code::IllegalConsumerGroup, error)),
                receipt_handle: request.receipt_handle,
            }));
        }
        if let Some(duration) = &request.invisible_duration {
            let ms = duration.seconds * 1_000 + i64::from(duration.nanos) / 1_000_000;
            if ms < 0 {
                return Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalInvisibleTime,
                        "the invisibleTime is too small. min is 0",
                    )),
                    receipt_handle: request.receipt_handle,
                }));
            }
            if ms > 43_200_000 {
                return Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalInvisibleTime,
                        "the invisibleTime is too large. max is 43200000",
                    )),
                    receipt_handle: request.receipt_handle,
                }));
            }
        }
        let Some((group, topic, queue_id, offset)) = decode_receipt(&request.receipt_handle) else {
            return Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
                status: Some(grpc_status(
                    messaging::Code::InvalidReceiptHandle,
                    "invalid receipt handle",
                )),
                receipt_handle: request.receipt_handle,
            }));
        };
        let now = std::time::Instant::now();
        let deadline = now
            + std::time::Duration::from_millis(duration_ms(&request.invisible_duration, 60_000));
        {
            let mut invisible = self.invisible.lock().unwrap();
            if let Some(entry) = invisible.iter_mut().find(|entry| {
                entry.group == group
                    && entry.topic == topic
                    && entry.queue_id == queue_id
                    && entry.offset == offset
            }) {
                entry.visible_at = deadline;
            } else {
                // 5.5.1 changeInvisibleDuration returns INTERNAL_SERVER_ERROR
                // when the POP lease / receipt handle is no longer active.
                return Ok(Response::new(
                    messaging::ChangeInvisibleDurationResponse {
                        status: Some(grpc_status(
                            messaging::Code::InternalServerError,
                            "changeInvisibleDuration failed: status is abnormal",
                        )),
                        receipt_handle: request.receipt_handle,
                    },
                ));
            }
        }
        // A retried message becomes deliverable without a new append, so wake
        // parked receives now (or when the invisibility window ends).
        let delay = deadline.saturating_duration_since(now);
        if delay.is_zero() {
            self.delivery_notify.notify_waiters();
        } else if delay <= std::time::Duration::from_secs(300) {
            let notify = Arc::clone(&self.delivery_notify);
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                notify.notify_waiters();
            });
        }
        Ok(Response::new(messaging::ChangeInvisibleDurationResponse {
            status: Some(status_ok()),
            receipt_handle: request.receipt_handle,
        }))
    }

    async fn telemetry(
        &self,
        request: Request<tonic::Streaming<messaging::TelemetryCommand>>,
    ) -> Result<Response<Self::TelemetryStream>, Status> {
        tracing::debug!("grpc Telemetry");
        if let Some(status) = client_id_required_status(&request) {
            // 5.5.1 validates the client context per TelemetryCommand and
            // responds with a Status-only TelemetryCommand while keeping the
            // stream open. Do the same for a missing client id.
            let (tx, rx) = tokio::sync::mpsc::channel::<
                Result<messaging::TelemetryCommand, Status>,
            >(16);
            let mut inbound = request.into_inner();
            tokio::spawn(async move {
                while let Ok(Some(_)) = inbound.message().await {
                    let response = messaging::TelemetryCommand {
                        status: Some(status.clone()),
                        command: None,
                    };
                    if tx.send(Ok(response)).await.is_err() {
                        break;
                    }
                }
            });
            return Ok(Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ));
        }
        // Acknowledge every client command and keep the session open: the 5.x
        // SDK treats a closed telemetry stream as a broken session.
        let client_id = request_client_id(&request);
        let remote_addr = request
            .remote_addr()
            .map(|addr| addr.to_string())
            .unwrap_or_default();
        let mut inbound = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let fifo_groups = Arc::clone(&self.fifo_groups);
        let client_request_timeouts = Arc::clone(&self.client_request_timeouts);
        let client_types = Arc::clone(&self.client_types);
        let client_settings = Arc::clone(&self.client_settings);
        let store = Arc::clone(&self.store);
        tokio::spawn(async move {
            while let Ok(Some(command)) = inbound.message().await {
                let reply = match command.command {
                    Some(messaging::telemetry_command::Command::Settings(settings)) => {
                        if settings.client_type.unwrap_or(0)
                            == messaging::ClientType::Unspecified as i32
                        {
                            messaging::TelemetryCommand {
                                status: Some(grpc_status(
                                    messaging::Code::BadRequest,
                                    "client_type is required in settings",
                                )),
                                command: None,
                            }
                        } else if settings.pub_sub.is_none() {
                            let _ = tx
                                .send(Err(Status::invalid_argument(
                                    "there is no publishing or subscription data in settings",
                                )))
                                .await;
                            break;
                        } else {
                            let mut validation_error: Option<String> = None;
                            match settings.pub_sub.as_ref() {
                                Some(messaging::settings::PubSub::Publishing(publishing)) => {
                                    for topic in &publishing.topics {
                                        if let Some(error) = grpc_validate_topic(&topic.name) {
                                            validation_error = Some(error);
                                            break;
                                        }
                                    }
                                    if validation_error.is_none() && !client_id.is_empty() {
                                        for topic in &publishing.topics {
                                            if !topic.name.is_empty() {
                                                store.register_producer(
                                                    &topic.name,
                                                    &client_id,
                                                    &remote_addr,
                                                );
                                            }
                                        }
                                    }
                                }
                                Some(messaging::settings::PubSub::Subscription(subscription)) => {
                                    let group = subscription
                                        .group
                                        .as_ref()
                                        .map(|group| group.name.as_str())
                                        .unwrap_or_default();
                                    if let Some(error) = grpc_validate_group(group) {
                                        validation_error = Some(error);
                                    }
                                    if validation_error.is_none() {
                                        let mut entries = Vec::new();
                                        for entry in &subscription.subscriptions {
                                            let Some(topic) = entry.topic.as_ref() else {
                                                continue;
                                            };
                                            if topic.name.is_empty() {
                                                continue;
                                            }
                                            if let Some(expression) = entry.expression.as_ref() {
                                                if expression.r#type
                                                    == messaging::FilterType::Sql as i32
                                                    && expression.expression.is_empty()
                                                {
                                                    validation_error =
                                                        Some("expression format is not correct".into());
                                                    break;
                                                }
                                            }
                                            let (expression, expression_type) =
                                                match entry.expression.as_ref() {
                                                    Some(expression) => (
                                                        expression.expression.clone(),
                                                        if expression.r#type
                                                            == messaging::FilterType::Sql as i32
                                                        {
                                                            "SQL92"
                                                        } else {
                                                            "TAG"
                                                        },
                                                    ),
                                                    None => ("*".to_string(), "TAG"),
                                                };
                                            entries.push((
                                                topic.name.clone(),
                                                expression,
                                                expression_type.to_string(),
                                            ));
                                        }
                                        if validation_error.is_none() {
                                            store.set_client_subscriptions(
                                                &client_id,
                                                group,
                                                &entries,
                                            );
                                        }
                                    }
                                }
                                None => {}
                            }
                            if let Some(error) = validation_error {
                                let _ = tx
                                    .send(Err(Status::invalid_argument(format!(
                                        "process client telemetryCommand failed. {error}"
                                    ))))
                                    .await;
                                break;
                            }
                            if !client_id.is_empty() {
                                if let Some(duration) = &settings.request_timeout {
                                    client_request_timeouts
                                        .lock()
                                        .unwrap()
                                        .insert(client_id.clone(), proto_duration_ms(duration));
                                }
                                if let Some(client_type) = settings.client_type {
                                    client_types
                                        .lock()
                                        .unwrap()
                                        .insert(client_id.clone(), client_type);
                                    client_settings
                                        .lock()
                                        .unwrap()
                                        .insert(client_id.clone(), settings.clone());
                                }
                            }
                            // The 5.x client's ClientSessionImpl resolves its
                            // settingsInitFuture only when the broker sends a
                            // Settings command back; a bare Status is ignored and
                            // the route fetch then times out. Answer with the
                            // server's view: producers get a body-size limit,
                            // consumers a Subscription.
                            messaging::TelemetryCommand {
                                status: Some(status_ok()),
                                command: Some(messaging::telemetry_command::Command::Settings(
                                    server_settings(&settings, &fifo_groups, &store),
                                )),
                            }
                        }
                    }
                    None => messaging::TelemetryCommand {
                        status: Some(grpc_status(
                            messaging::Code::BadRequest,
                            "telemetry command is required",
                        )),
                        command: None,
                    },
                };
                if tx.send(Ok(reply)).await.is_err() {
                    break;
                }
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }

    async fn notify_client_termination(
        &self,
        request: Request<messaging::NotifyClientTerminationRequest>,
    ) -> Result<Response<messaging::NotifyClientTerminationResponse>, Status> {
        require_client_id!(request, messaging::NotifyClientTerminationResponse);
        let client_id = request
            .metadata()
            .get("x-mq-client-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| {
                request
                    .remote_addr()
                    .map(|addr| addr.to_string())
                    .unwrap_or_else(|| "unknown".to_string())
            });
        let request = request.into_inner();
        // 5.5.1 removeAndGetClientSettings: the settings are removed even when
        // the client type is not recognized.
        let settings = self
            .client_settings
            .lock()
            .unwrap()
            .remove(&client_id);
        let Some(settings) = settings else {
            return Ok(Response::new(messaging::NotifyClientTerminationResponse {
                status: Some(grpc_status(
                    messaging::Code::UnrecognizedClientType,
                    "cannot find client settings for this client",
                )),
            }));
        };
        let client_type = settings.client_type.unwrap_or(0);
        let is_consumer = client_type == messaging::ClientType::PushConsumer as i32
            || client_type == messaging::ClientType::SimpleConsumer as i32
            || client_type == messaging::ClientType::LitePushConsumer as i32
            || client_type == messaging::ClientType::LiteSimpleConsumer as i32;
        if is_consumer {
            let group = request
                .group
                .as_ref()
                .map(|group| group.name.as_str())
                .unwrap_or_default();
            if let Some(error) = grpc_validate_group(group) {
                return Ok(Response::new(messaging::NotifyClientTerminationResponse {
                    status: Some(grpc_status(
                        messaging::Code::IllegalConsumerGroup,
                        error,
                    )),
                }));
            }
            self.store.remove_client_subscriptions(&client_id);
        } else if client_type != messaging::ClientType::Producer as i32 {
            return Ok(Response::new(messaging::NotifyClientTerminationResponse {
                status: Some(grpc_status(
                    messaging::Code::UnrecognizedClientType,
                    client_type_name(client_type),
                )),
            }));
        }
        if client_type == messaging::ClientType::LitePushConsumer as i32
            || client_type == messaging::ClientType::LiteSimpleConsumer as i32
        {
            // 5.5.1 offlineClientLiteSubscription: COMPLETE_REMOVE for the
            // client's subscription group/topic.
            if let Some(messaging::settings::PubSub::Subscription(subscription)) =
                settings.pub_sub.as_ref()
            {
                if let (Some(group), Some(entry)) = (
                    subscription.group.as_ref(),
                    subscription.subscriptions.first(),
                ) {
                    if let Some(topic) = entry.topic.as_ref() {
                        self.store.sync_lite_subscription_for_client(
                            &client_id,
                            &group.name,
                            &topic.name,
                            "COMPLETE_REMOVE",
                            &[],
                        );
                    }
                }
            }
        }
        self.client_types.lock().unwrap().remove(&client_id);
        self.store.unregister_client(&client_id);
        self.clients
            .lock()
            .unwrap()
            .retain(|entry| entry.client_id != client_id);
        Ok(Response::new(messaging::NotifyClientTerminationResponse {
            status: Some(grpc_status(messaging::Code::Ok, "OK")),
        }))
    }

    async fn end_transaction(
        &self,
        request: Request<messaging::EndTransactionRequest>,
    ) -> Result<Response<messaging::EndTransactionResponse>, Status> {
        require_client_id!(request, messaging::EndTransactionResponse);
        let request = request.into_inner();
        let request_topic = request
            .topic
            .as_ref()
            .map(|topic| topic.name.as_str())
            .unwrap_or_default();
        if let Some(error) = grpc_validate_topic(request_topic) {
            return Ok(Response::new(messaging::EndTransactionResponse {
                status: Some(grpc_status(
                    messaging::Code::IllegalTopic,
                    error,
                )),
            }));
        }
        if request.transaction_id.trim().is_empty() {
            return Ok(Response::new(messaging::EndTransactionResponse {
                status: Some(grpc_status(
                    messaging::Code::InvalidTransactionId,
                    "transaction id cannot be empty",
                )),
            }));
        }
        let status = match request.resolution {
            value if value == messaging::TransactionResolution::Commit as i32 => {
                match self
                    .store
                    .commit_half(&request.transaction_id, &request.message_id)
                {
                    Ok(Some(_)) => status_ok(),
                    Ok(None) => grpc_status(messaging::Code::NotFound, "half message not found"),
                    Err(err) => grpc_status(messaging::Code::InternalServerError, err.to_string()),
                }
            }
            value if value == messaging::TransactionResolution::Rollback as i32 => {
                if self
                    .store
                    .rollback_half(&request.transaction_id, &request.message_id)
                {
                    status_ok()
                } else {
                    grpc_status(messaging::Code::NotFound, "half message not found")
                }
            }
            _ => {
                // 5.5.1 sends a one-way transaction request with
                // TRANSACTION_NOT_TYPE for UNKNOWN and returns OK when the
                // half message exists; the half message stays pending.
                if self
                    .store
                    .find_half(&request.transaction_id, &request.message_id)
                    .is_some()
                {
                    status_ok()
                } else {
                    grpc_status(messaging::Code::NotFound, "half message not found")
                }
            }
        };
        Ok(Response::new(messaging::EndTransactionResponse {
            status: Some(status),
        }))
    }
}

#[tonic::async_trait]
impl Admin for AdminSvc {
    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
        }))
    }

    async fn stats(
        &self,
        _request: Request<StatsRequest>,
    ) -> Result<Response<StatsResponse>, Status> {
        Ok(Response::new(StatsResponse {
            send_total: self.metrics.send_total.load(Ordering::Relaxed),
            message_bytes: self.metrics.message_bytes.load(Ordering::Relaxed),
            commitlog_bytes: self.store.commitlog_bytes(),
            pending_half: self.store.pending_half_count() as u64,
            topics: self.store.topic_names().len() as u32,
        }))
    }

    async fn tx_status(
        &self,
        request: Request<TxStatusRequest>,
    ) -> Result<Response<TxStatusResponse>, Status> {
        let tx_id = request.into_inner().tx_id;
        let pending = self.store.pending_half().iter().any(|h| h.tx_id == tx_id);
        Ok(Response::new(TxStatusResponse { tx_id, pending }))
    }

    async fn index_query(
        &self,
        request: Request<IndexQueryRequest>,
    ) -> Result<Response<IndexQueryResponse>, Status> {
        let request = request.into_inner();
        let limit = request.limit.clamp(1, 1000) as usize;
        let messages = if request.key.is_empty() {
            self.store
                .query_by_time(request.from_ms, request.to_ms, limit)
        } else {
            self.store.query_by_key(&request.topic, &request.key, limit)
        }
        .map_err(|err| Status::internal(err.to_string()))?;
        Ok(Response::new(IndexQueryResponse {
            messages: messages
                .into_iter()
                .map(|msg| IndexMessage {
                    msg_id: msg.msg_id,
                    topic: msg.topic,
                    queue_id: msg.queue_id,
                    queue_offset: msg.queue_offset,
                    physical_offset: msg.physical_offset,
                    born_timestamp: msg.born_timestamp,
                    properties: msg.properties,
                })
                .collect(),
        }))
    }

    async fn send_message(
        &self,
        request: Request<SendMessageRequest>,
    ) -> Result<Response<SendMessageResponse>, Status> {
        let request = request.into_inner();
        if request.topic.is_empty() || request.body.is_empty() {
            return Err(Status::invalid_argument("topic and body are required"));
        }
        let now = mq_common::now_ms();
        let properties = if request.keys.is_empty() {
            String::new()
        } else {
            format!("KEYS\u{1}{}\u{2}", request.keys)
        };
        let msg = StoredMessage {
            msg_id: mq_protocol::message::new_msg_id(),
            topic: request.topic,
            queue_id: request.queue_id,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: now,
            born_host: [0; 4],
            born_port: 0,
            store_timestamp: now,
            store_host: [0; 4],
            store_port: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: Bytes::from(request.body),
            properties,
        };
        let stored = self
            .store
            .append(msg)
            .map_err(|err| Status::internal(err.to_string()))?;
        Ok(Response::new(SendMessageResponse {
            msg_id: stored.msg_id,
            queue_offset: stored.queue_offset,
            physical_offset: stored.physical_offset,
        }))
    }

    async fn pull_message(
        &self,
        request: Request<PullMessageRequest>,
    ) -> Result<Response<PullMessageResponse>, Status> {
        let request = request.into_inner();
        let max = request.max.clamp(1, 1000) as usize;
        let (messages, next_offset, _) = self
            .store
            .read(&request.topic, request.queue_id, request.offset, max)
            .map_err(|err| Status::internal(err.to_string()))?;
        Ok(Response::new(PullMessageResponse {
            messages: messages
                .into_iter()
                .map(|msg| IndexMessage {
                    msg_id: msg.msg_id,
                    topic: msg.topic,
                    queue_id: msg.queue_id,
                    queue_offset: msg.queue_offset,
                    physical_offset: msg.physical_offset,
                    born_timestamp: msg.born_timestamp,
                    properties: msg.properties,
                })
                .collect(),
            next_offset,
        }))
    }
}

/// Subset of the upstream `apache.rocketmq.v2.Admin` control plane.
#[derive(Clone)]
pub struct MessagingAdminSvc {
    store: Arc<BrokerStore>,
    advertise: Arc<String>,
    clients: ClientRegistry,
    client_settings: Arc<std::sync::Mutex<std::collections::HashMap<String, messaging::Settings>>>,
    auth: Option<Arc<crate::grpc_auth::GrpcAuth>>,
}

impl MessagingAdminSvc {
    #[allow(clippy::result_large_err)]
    fn authorize_admin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let Some(auth) = &self.auth else {
            return Ok(());
        };
        let Some(access_key) = request.extensions().get::<crate::grpc_auth::AccessKey>() else {
            return Err(Status::unauthenticated(
                "x-mq-authorization metadata is missing",
            ));
        };
        if auth.is_admin(&access_key.0) {
            Ok(())
        } else {
            Err(Status::permission_denied(
                "access key is not allowed to perform administrative operations",
            ))
        }
    }
}

#[tonic::async_trait]
impl MqAdmin for MessagingAdminSvc {
    async fn admin_send_message(
        &self,
        request: Request<messaging::AdminSendMessageRequest>,
    ) -> Result<Response<messaging::AdminSendMessageResponse>, Status> {
        let request = request.into_inner();
        let topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        if topic.is_empty() || request.body.is_empty() {
            return Ok(Response::new(messaging::AdminSendMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "topic and body are required",
                )),
                message_id: String::new(),
            }));
        }
        let msg_id = mq_protocol::message::new_msg_id();
        let mut properties = String::new();
        for (key, value) in &request.user_properties {
            properties.push_str(key);
            properties.push('\u{1}');
            properties.push_str(value);
            properties.push('\u{2}');
        }
        if let Some(tag) = request.tag.filter(|tag| !tag.is_empty()) {
            properties.push_str("TAGS\u{1}");
            properties.push_str(&tag);
            properties.push('\u{2}');
        }
        if let Some(key) = request.key.filter(|key| !key.is_empty()) {
            properties.push_str("KEYS\u{1}");
            properties.push_str(&key);
            properties.push('\u{2}');
        }
        properties.push_str("UNIQ_KEY\u{1}");
        properties.push_str(&msg_id);
        properties.push('\u{2}');
        let now = mq_common::now_ms();
        let stored = StoredMessage {
            msg_id: msg_id.clone(),
            topic,
            queue_id: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: now,
            born_host: [127, 0, 0, 1],
            born_port: 0,
            store_timestamp: now,
            store_host: [127, 0, 0, 1],
            store_port: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: bytes::Bytes::from(request.body),
            properties,
        };
        Ok(Response::new(match self.store.append(stored) {
            Ok(saved) => messaging::AdminSendMessageResponse {
                status: Some(status_ok()),
                message_id: saved.msg_id,
            },
            Err(err) => messaging::AdminSendMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::InternalServerError,
                    err.to_string(),
                )),
                message_id: String::new(),
            },
        }))
    }

    async fn describe_topic_status(
        &self,
        request: Request<messaging::DescribeTopicStatusRequest>,
    ) -> Result<Response<messaging::DescribeTopicStatusResponse>, Status> {
        let topic = request
            .into_inner()
            .topic
            .map(|topic| topic.name)
            .unwrap_or_default();
        if topic.is_empty() {
            return Ok(Response::new(messaging::DescribeTopicStatusResponse {
                status: Some(grpc_status(
                    messaging::Code::IllegalTopic,
                    "topic is required",
                )),
                topic_message_type: messaging::MessageType::Unspecified as i32,
                ..Default::default()
            }));
        }
        Ok(Response::new(messaging::DescribeTopicStatusResponse {
            status: Some(status_ok()),
            topic_message_type: messaging::MessageType::Normal as i32,
            description: None,
            create_timestamp: None,
            tags: std::collections::HashMap::new(),
        }))
    }

    async fn get_topic_route(
        &self,
        request: Request<messaging::GetTopicRouteRequest>,
    ) -> Result<Response<messaging::GetTopicRouteResponse>, Status> {
        let topic = request
            .into_inner()
            .topic
            .map(|topic| topic.name)
            .unwrap_or_default();
        if topic.is_empty() {
            return Ok(Response::new(messaging::GetTopicRouteResponse {
                status: Some(grpc_status(
                    messaging::Code::IllegalTopic,
                    "topic is required",
                )),
                topic_route_data: String::new(),
            }));
        }
        let route = mq_protocol::route::TopicRouteData::single_broker(
            "DefaultCluster",
            self.advertise.to_string(),
            self.advertise.to_string(),
            self.store.topic_queue_nums(&topic).0,
        );
        let json = match route.to_json() {
            Ok(bytes) => String::from_utf8_lossy(&bytes).to_string(),
            Err(err) => {
                return Ok(Response::new(messaging::GetTopicRouteResponse {
                    status: Some(grpc_status(
                        messaging::Code::InternalServerError,
                        err.to_string(),
                    )),
                    topic_route_data: String::new(),
                }));
            }
        };
        Ok(Response::new(messaging::GetTopicRouteResponse {
            status: Some(status_ok()),
            topic_route_data: json,
        }))
    }

    async fn get_proxy_runtime_stats(
        &self,
        _request: Request<messaging::GetProxyRuntimeStatsRequest>,
    ) -> Result<Response<messaging::GetProxyRuntimeStatsResponse>, Status> {
        prune_clients(&self.clients);
        let clients = self.clients.lock().unwrap();
        let producers = clients
            .iter()
            .filter(|client| client.client_type == messaging::ClientType::Producer as i32)
            .count() as i64;
        let consumers = clients
            .iter()
            .filter(|client| {
                client.client_type == messaging::ClientType::PushConsumer as i32
                    || client.client_type == messaging::ClientType::SimpleConsumer as i32
            })
            .count() as i64;
        let connections = clients.len() as i64;
        drop(clients);
        Ok(Response::new(messaging::GetProxyRuntimeStatsResponse {
            status: Some(status_ok()),
            proxy_name: self.advertise.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            in_tps: 0.0,
            out_tps: 0.0,
            connections,
            producers,
            consumers,
        }))
    }

    async fn list_subscription(
        &self,
        request: Request<messaging::ListSubscriptionRequest>,
    ) -> Result<Response<messaging::ListSubscriptionResponse>, Status> {
        let request = request.into_inner();
        let topic_filter = request.topic.map(|topic| topic.name).unwrap_or_default();
        let group_filter = request.group.map(|group| group.name).unwrap_or_default();
        prune_clients(&self.clients);
        let online_groups: std::collections::HashSet<String> = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .filter(|client| !client.group.is_empty())
            .map(|client| client.group.clone())
            .collect();
        let subscriptions = self
            .store
            .subscriptions()
            .into_iter()
            .filter(|(group, topic, _, _)| {
                (group_filter.is_empty() || *group == group_filter)
                    && (topic_filter.is_empty() || *topic == topic_filter)
            })
            .map(|(group, topic, sub, expression_type)| {
                let online = online_groups.contains(&group)
                    || !self.store.consumer_ids(&group).is_empty();
                messaging::SubscriptionInfo {
                    group: Some(messaging::Resource {
                        resource_namespace: String::new(),
                        name: group,
                    }),
                    topic: Some(messaging::Resource {
                        resource_namespace: String::new(),
                        name: topic,
                    }),
                    expression: Some(messaging::FilterExpression {
                        r#type: filter_type(&expression_type),
                        expression: sub,
                    }),
                    online,
                    last_update_timestamp: None,
                    message_model: messaging::MessageModel::Clustering as i32,
                    subscription_consistency: true,
                }
            })
            .collect();
        Ok(Response::new(messaging::ListSubscriptionResponse {
            status: Some(status_ok()),
            subscription_info: subscriptions,
        }))
    }

    async fn describe_group_accumulation(
        &self,
        request: Request<messaging::DescribeGroupAccumulationRequest>,
    ) -> Result<Response<messaging::DescribeGroupAccumulationResponse>, Status> {
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        if group.is_empty() {
            return Ok(Response::new(
                messaging::DescribeGroupAccumulationResponse {
                    status: Some(grpc_status(
                        messaging::Code::BadRequest,
                        "group is required",
                    )),
                    ..Default::default()
                },
            ));
        }
        let topics: Vec<String> = if request.topics.is_empty() {
            self.store.topic_names()
        } else {
            request
                .topics
                .into_iter()
                .map(|topic| topic.name)
                .filter(|name| !name.is_empty())
                .collect()
        };
        let mut total_ready = 0i64;
        let mut per_topic = std::collections::HashMap::new();
        for topic in topics {
            let mut ready = 0i64;
            for queue_id in 0..self.store.topic_queue_nums(&topic).0.max(1) {
                let max = self.store.max_offset(&topic, queue_id);
                let committed = self.store.query_offset(&group, &topic, queue_id);
                ready += (max - committed).max(0);
            }
            total_ready += ready;
            per_topic.insert(
                topic,
                messaging::describe_group_accumulation_response::GroupAccumulation {
                    inflight_messages: 0,
                    ready_messages: ready,
                    accumulation: ready,
                    deliver_delay_time: None,
                    last_consume_timestamp: 0,
                },
            );
        }
        Ok(Response::new(
            messaging::DescribeGroupAccumulationResponse {
                status: Some(status_ok()),
                accumulation: Some(
                    messaging::describe_group_accumulation_response::GroupAccumulation {
                        inflight_messages: 0,
                        ready_messages: total_ready,
                        accumulation: total_ready,
                        deliver_delay_time: None,
                        last_consume_timestamp: 0,
                    },
                ),
                topic_accumulation: per_topic,
                lite_topic_accumulation: std::collections::HashMap::new(),
            },
        ))
    }

    async fn query_message(
        &self,
        request: Request<messaging::ListMessageRequest>,
    ) -> Result<Response<messaging::ListMessageResponse>, Status> {
        let request = request.into_inner();
        let topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        let max = request.max_message_nums.clamp(1, 200) as usize;
        let begin = timestamp_ms(&request.begin_timestamp, 0);
        let end = timestamp_ms(&request.end_timestamp, mq_common::now_ms());
        let messages = match request.search_key {
            Some(messaging::list_message_request::SearchKey::MessageId(message_id)) => {
                self.store.message_by_id(&message_id).into_iter().collect()
            }
            Some(messaging::list_message_request::SearchKey::MessageKey(key)) => self
                .store
                .query_by_key(&topic, &key, max)
                .unwrap_or_default(),
            Some(messaging::list_message_request::SearchKey::Subscription(key)) => self
                .store
                .query_by_key(&topic, &key, max)
                .unwrap_or_default(),
            Some(messaging::list_message_request::SearchKey::LiteTopic(_)) | None => {
                if topic.is_empty() {
                    return Ok(Response::new(messaging::ListMessageResponse {
                        status: Some(grpc_status(
                            messaging::Code::BadRequest,
                            "topic or search key is required",
                        )),
                        messages: Vec::new(),
                        scroll_id: String::new(),
                    }));
                }
                self.store
                    .query_by_time(begin, end, max)
                    .unwrap_or_default()
            }
        };
        let messages = messages
            .into_iter()
            .map(|stored| {
                let mut message = message_to_proto("", stored, 1);
                if let Some(system) = message.system_properties.as_mut() {
                    system.receipt_handle = None;
                    system.invisible_duration = None;
                    system.delivery_attempt = None;
                }
                message
            })
            .collect();
        Ok(Response::new(messaging::ListMessageResponse {
            status: Some(status_ok()),
            messages,
            scroll_id: String::new(),
        }))
    }

    async fn reset_group_offset(
        &self,
        request: Request<messaging::ResetGroupOffsetRequest>,
    ) -> Result<Response<messaging::ResetGroupOffsetResponse>, Status> {
        self.authorize_admin(&request)?;
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            return Ok(Response::new(messaging::ResetGroupOffsetResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group and topic are required",
                )),
            }));
        }
        let timestamp = timestamp_ms(&request.reset_timestamp, mq_common::now_ms());
        for queue_id in 0..self.store.topic_queue_nums(&topic).0.max(1) {
            let offset = self.store.offset_by_timestamp(&topic, queue_id, timestamp);
            self.store.update_offset(&group, &topic, queue_id, offset);
        }
        Ok(Response::new(messaging::ResetGroupOffsetResponse {
            status: Some(status_ok()),
        }))
    }

    async fn list_consumer_connection(
        &self,
        request: Request<messaging::ListConsumerConnectionRequest>,
    ) -> Result<Response<messaging::ListConsumerConnectionResponse>, Status> {
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        prune_clients(&self.clients);
        let settings_snapshot = self.client_settings.lock().unwrap().clone();
        let mut clients: Vec<messaging::ClientInfo> = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .filter(|client| group.is_empty() || client.group == group)
            .map(|client| {
                let user_agent = settings_snapshot
                    .get(&client.client_id)
                    .and_then(|settings| settings.user_agent.as_ref());
                let language = user_agent
                    .map(|user_agent| grpc_ua_language(user_agent.language))
                    .unwrap_or("RUST")
                    .to_string();
                let version = user_agent
                    .map(|user_agent| user_agent.version.clone())
                    .filter(|version| !version.is_empty())
                    .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string());
                messaging::ClientInfo {
                    client_id: client.client_id.clone(),
                    version,
                    language,
                    hostname: String::new(),
                    egress_ip: client.egress_ip.clone(),
                    message_model: messaging::MessageModel::Clustering as i32,
                }
            })
            .collect();
        let mut known: std::collections::HashSet<String> = clients
            .iter()
            .map(|client| client.client_id.clone())
            .collect();
        let groups: Vec<String> = if group.is_empty() {
            self.store.subscription_groups()
        } else {
            vec![group]
        };
        for remoting_group in groups {
            for client_id in self.store.consumer_ids(&remoting_group) {
                if !known.insert(client_id.clone()) {
                    continue;
                }
                let addr = self.store.consumer_addr(&client_id);
                let egress_ip = addr
                    .rsplit_once(':')
                    .map(|(host, _)| host.to_string())
                    .unwrap_or(addr);
                let (language, version) = self.store.consumer_meta(&client_id);
                clients.push(messaging::ClientInfo {
                    client_id,
                    version,
                    language: if language.is_empty() {
                        "UNKNOWN".to_string()
                    } else {
                        language
                    },
                    hostname: String::new(),
                    egress_ip,
                    message_model: if self.store.is_broadcast_consumer(&remoting_group) {
                        messaging::MessageModel::Broadcasting as i32
                    } else {
                        messaging::MessageModel::Clustering as i32
                    },
                });
            }
        }
        Ok(Response::new(messaging::ListConsumerConnectionResponse {
            status: Some(status_ok()),
            client_info: clients,
        }))
    }

    async fn get_consumer_running_info(
        &self,
        request: Request<messaging::GetConsumerRunningInfoRequest>,
    ) -> Result<Response<messaging::GetConsumerRunningInfoResponse>, Status> {
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        prune_clients(&self.clients);
        let client = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .find(|client| client.client_id == request.client_id)
            .cloned();
        let Some(client) = client else {
            return Ok(Response::new(messaging::GetConsumerRunningInfoResponse {
                status: Some(grpc_status(
                    messaging::Code::NotFound,
                    "client is not connected",
                )),
                consumer_running_info: None,
            }));
        };
        let mut properties = std::collections::HashMap::new();
        properties.insert("clientId".to_string(), client.client_id.clone());
        properties.insert("group".to_string(), client.group.clone());
        properties.insert("clientType".to_string(), client.client_type.to_string());
        properties.insert("lastSeenMs".to_string(), client.last_seen_ms.to_string());
        let group_subscriptions: Vec<(String, String, String)> = self
            .store
            .subscriptions()
            .into_iter()
            .filter(|(subscription_group, _, _, _)| {
                subscription_group == &group || group.is_empty()
            })
            .map(|(_, topic, sub, expression)| (topic, sub, expression))
            .collect();
        let subscriptions = group_subscriptions
            .iter()
            .map(|(topic, sub, expression_type)| {
                (
                    topic.clone(),
                    messaging::FilterExpression {
                        r#type: filter_type(expression_type),
                        expression: sub.clone(),
                    },
                )
            })
            .collect();
        let mut message_queue_table = Vec::new();
        let mut consume_status_table = std::collections::HashMap::new();
        for (topic, _, _) in &group_subscriptions {
            consume_status_table.insert(
                topic.clone(),
                messaging::ConsumeStatus {
                    receive_rt: 0.0,
                    receive_tps: 0.0,
                    consume_rt: 0.0,
                    consume_ok_tps: 0.0,
                    consume_failed_tps: 0.0,
                    consume_failed_msgs: 0,
                },
            );
            for queue_id in 0..self.store.topic_queue_nums(topic).0.max(1) {
                let commit_offset = self.store.query_offset(&group, topic, queue_id);
                let min_offset = self.store.min_offset(topic, queue_id);
                let max_offset = self.store.max_offset(topic, queue_id);
                message_queue_table.push(messaging::MessageQueueItem {
                    message_queue: Some(messaging::MessageQueue {
                        topic: Some(messaging::Resource {
                            resource_namespace: String::new(),
                            name: topic.clone(),
                        }),
                        id: queue_id,
                        ..Default::default()
                    }),
                    process_queue_info: Some(messaging::ProcessQueueInfo {
                        commit_offset,
                        cached_msg_min_offset: min_offset,
                        cached_msg_max_offset: max_offset,
                        cached_msg_count: (max_offset - min_offset).max(0) as i32,
                        cached_msg_size_in_mib: 0,
                        locked: true,
                        try_unlock_times: 0,
                        last_lock_timestamp: 0,
                        dropped: false,
                        last_pull_timestamp: 0,
                        last_consume_timestamp: 0,
                    }),
                });
            }
        }
        Ok(Response::new(messaging::GetConsumerRunningInfoResponse {
            status: Some(status_ok()),
            consumer_running_info: Some(messaging::ConsumerRunningInfo {
                properties,
                subscriptions,
                message_queue_table,
                consume_status_table,
            }),
        }))
    }

    async fn describe_subscription(
        &self,
        request: Request<messaging::DescribeSubscriptionRequest>,
    ) -> Result<Response<messaging::DescribeSubscriptionResponse>, Status> {
        let request = request.into_inner();
        let group_filter = request.group.map(|group| group.name).unwrap_or_default();
        let topic_filter = request.topic.map(|topic| topic.name).unwrap_or_default();
        if group_filter.is_empty() && topic_filter.is_empty() {
            return Ok(Response::new(messaging::DescribeSubscriptionResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group or topic is required",
                )),
                client_subscription_info: Vec::new(),
            }));
        }
        prune_clients(&self.clients);
        let clients = self.clients.lock().unwrap().clone();
        let mut infos = Vec::new();
        for (group, topic, sub, expression_type) in self.store.subscriptions() {
            if (!group_filter.is_empty() && group != group_filter)
                || (!topic_filter.is_empty() && topic != topic_filter)
            {
                continue;
            }
            for client in clients.iter().filter(|client| client.group == group) {
                infos.push(
                    messaging::describe_subscription_response::ClientSubscriptionInfo {
                        client_info: Some(messaging::ClientInfo {
                            client_id: client.client_id.clone(),
                            version: env!("CARGO_PKG_VERSION").to_string(),
                            language: "RUST".to_string(),
                            hostname: String::new(),
                            egress_ip: client.egress_ip.clone(),
                            message_model: messaging::MessageModel::Clustering as i32,
                        }),
                        subscription_info: Some(messaging::SubscriptionInfo {
                            group: Some(messaging::Resource {
                                resource_namespace: String::new(),
                                name: group.clone(),
                            }),
                            topic: Some(messaging::Resource {
                                resource_namespace: String::new(),
                                name: topic.clone(),
                            }),
                            expression: Some(messaging::FilterExpression {
                                r#type: filter_type(&expression_type),
                                expression: sub.clone(),
                            }),
                            online: true,
                            last_update_timestamp: None,
                            message_model: messaging::MessageModel::Clustering as i32,
                            subscription_consistency: true,
                        }),
                    },
                );
            }
        }
        Ok(Response::new(messaging::DescribeSubscriptionResponse {
            status: Some(status_ok()),
            client_subscription_info: infos,
        }))
    }

    async fn delete_subscription(
        &self,
        request: Request<messaging::DeleteSubscriptionRequest>,
    ) -> Result<Response<messaging::DeleteSubscriptionResponse>, Status> {
        self.authorize_admin(&request)?;
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        let topic = request.topic.map(|topic| topic.name).unwrap_or_default();
        if group.is_empty() || topic.is_empty() {
            return Ok(Response::new(messaging::DeleteSubscriptionResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group and topic are required",
                )),
            }));
        }
        self.store.remove_subscription(&group, &topic);
        Ok(Response::new(messaging::DeleteSubscriptionResponse {
            status: Some(status_ok()),
        }))
    }

    async fn query_time_span(
        &self,
        request: Request<messaging::QueryTimeSpanRequest>,
    ) -> Result<Response<messaging::QueryTimeSpanResponse>, Status> {
        let request = request.into_inner();
        let group = request.group.map(|group| group.name).unwrap_or_default();
        if group.is_empty() {
            return Ok(Response::new(messaging::QueryTimeSpanResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "group is required",
                )),
                queue_time_span_list: Vec::new(),
            }));
        }
        let mut topics: Vec<String> = request
            .topics
            .into_iter()
            .map(|topic| topic.name)
            .filter(|name| !name.is_empty())
            .collect();
        if topics.is_empty() {
            topics = self
                .store
                .subscriptions_for_group(&group)
                .into_iter()
                .map(|(topic, _, _)| topic)
                .collect();
        }
        let mut list = Vec::new();
        for topic in topics {
            let queues = self.store.topic_queue_nums(&topic).0.max(1);
            for queue_id in 0..queues {
                let max = self.store.max_offset(&topic, queue_id);
                let commit = self.store.query_offset(&group, &topic, queue_id).min(max);
                let (min_timestamp, max_timestamp) = if max > 0 {
                    let first = self
                        .store
                        .read(&topic, queue_id, 0, 1)
                        .unwrap_or_default()
                        .0
                        .first()
                        .map(|message| message.store_timestamp)
                        .unwrap_or(0);
                    let last = self
                        .store
                        .read(&topic, queue_id, max - 1, 1)
                        .unwrap_or_default()
                        .0
                        .first()
                        .map(|message| message.store_timestamp)
                        .unwrap_or(0);
                    (first, last)
                } else {
                    (0, 0)
                };
                let consume_timestamp = if commit < max {
                    self.store
                        .read(&topic, queue_id, commit, 1)
                        .ok()
                        .and_then(|(messages, _, _)| {
                            messages.first().map(|message| message.store_timestamp)
                        })
                        .unwrap_or(0)
                } else {
                    mq_common::now_ms()
                };
                list.push(messaging::query_time_span_response::QueueTimeSpan {
                    message_queue: Some(messaging::MessageQueue {
                        topic: Some(messaging::Resource {
                            resource_namespace: String::new(),
                            name: topic.clone(),
                        }),
                        id: queue_id,
                        ..Default::default()
                    }),
                    min_timestamp,
                    max_timestamp,
                    consume_timestamp,
                    delay_time_ms: (max_timestamp - consume_timestamp).max(0),
                });
            }
        }
        Ok(Response::new(messaging::QueryTimeSpanResponse {
            status: Some(status_ok()),
            queue_time_span_list: list,
        }))
    }

    async fn print_thread_stack_trace(
        &self,
        request: Request<messaging::PrintThreadStackTraceRequest>,
    ) -> Result<Response<messaging::PrintThreadStackTraceResponse>, Status> {
        let request = request.into_inner();
        prune_clients(&self.clients);
        let client = self
            .clients
            .lock()
            .unwrap()
            .iter()
            .find(|client| client.client_id == request.client_id)
            .cloned();
        let Some(client) = client else {
            return Ok(Response::new(messaging::PrintThreadStackTraceResponse {
                status: Some(grpc_status(
                    messaging::Code::NotFound,
                    "client is not connected",
                )),
                thread_stack_trace: None,
            }));
        };
        Ok(Response::new(messaging::PrintThreadStackTraceResponse {
            status: Some(status_ok()),
            thread_stack_trace: Some(format!(
                "thread stack traces are not collected by mq-rust; client {} (group {}) is connected",
                client.client_id, client.group
            )),
        }))
    }

    async fn verify_message(
        &self,
        request: Request<messaging::VerifyMessageRequest>,
    ) -> Result<Response<messaging::VerifyMessageResponse>, Status> {
        let request = request.into_inner();
        if request.client_id.is_empty() || request.message_id.is_empty() {
            return Ok(Response::new(messaging::VerifyMessageResponse {
                status: Some(grpc_status(
                    messaging::Code::BadRequest,
                    "client_id and message_id are required",
                )),
            }));
        }
        if self.store.message_by_id(&request.message_id).is_none() {
            return Ok(Response::new(messaging::VerifyMessageResponse {
                status: Some(grpc_status(messaging::Code::NotFound, "message not found")),
            }));
        }
        Ok(Response::new(messaging::VerifyMessageResponse {
            status: Some(status_ok()),
        }))
    }

    async fn change_log_level(
        &self,
        request: Request<messaging::ChangeLogLevelRequest>,
    ) -> Result<Response<messaging::ChangeLogLevelResponse>, Status> {
        self.authorize_admin(&request)?;
        let level = match request.into_inner().level {
            value if value == messaging::change_log_level_request::Level::Trace as i32 => "trace",
            value if value == messaging::change_log_level_request::Level::Debug as i32 => "debug",
            value if value == messaging::change_log_level_request::Level::Warn as i32 => "warn",
            value if value == messaging::change_log_level_request::Level::Error as i32 => "error",
            _ => "info",
        };
        let remark = match mq_observability::set_log_level(level) {
            Ok(()) => format!("log level set to {level}"),
            Err(err) => format!("failed to set log level: {err}"),
        };
        Ok(Response::new(messaging::ChangeLogLevelResponse { remark }))
    }
}

pub struct GrpcTls {
    pub cert: String,
    pub key: String,
    pub client_ca: Option<String>,
    pub reload_ms: u64,
}

fn load_tls(
    tls: &GrpcTls,
) -> Result<tonic::transport::ServerTlsConfig, Box<dyn std::error::Error + Send + Sync>> {
    let identity =
        tonic::transport::Identity::from_pem(std::fs::read(&tls.cert)?, std::fs::read(&tls.key)?);
    let mut config = tonic::transport::ServerTlsConfig::new().identity(identity);
    if let Some(ca) = &tls.client_ca {
        config = config.client_ca_root(tonic::transport::Certificate::from_pem(std::fs::read(ca)?));
    }
    Ok(config)
}

fn tls_mtime(tls: &GrpcTls) -> std::time::SystemTime {
    let mut latest = std::time::SystemTime::UNIX_EPOCH;
    for path in [Some(&tls.cert), Some(&tls.key), tls.client_ca.as_ref()]
        .into_iter()
        .flatten()
    {
        if let Ok(meta) = std::fs::metadata(path) {
            if let Ok(modified) = meta.modified() {
                latest = latest.max(modified);
            }
        }
    }
    latest
}

#[allow(clippy::too_many_arguments)]
pub async fn serve(
    addr: SocketAddr,
    store: Arc<BrokerStore>,
    metrics: Arc<Metrics>,
    tls: Option<GrpcTls>,
    advertise: Arc<String>,
    auth: Option<Arc<crate::grpc_auth::GrpcAuth>>,
    delivery_notify: Arc<tokio::sync::Notify>,
    fifo_groups: Arc<Vec<String>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    tracing::info!(%addr, tls = tls.is_some(), "grpc messaging server listening");
    let svc = AdminSvc {
        store: Arc::clone(&store),
        metrics,
    };
    let clients: ClientRegistry = Arc::new(std::sync::Mutex::new(Vec::new()));
    let client_settings: Arc<
        std::sync::Mutex<std::collections::HashMap<String, messaging::Settings>>,
    > = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let messaging_admin = MessagingAdminSvc {
        store: Arc::clone(&store),
        advertise: Arc::clone(&advertise),
        clients: Arc::clone(&clients),
        client_settings: Arc::clone(&client_settings),
        auth: auth.clone(),
    };
    let messaging = MessagingSvc {
        store,
        advertise,
        invisible: Arc::new(std::sync::Mutex::new(Vec::new())),
        clients,
        client_request_timeouts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        client_types: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        client_settings,
        auth: auth.clone(),
        delivery_notify,
        fifo_groups,
        delivery_attempts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        acked: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
    };
    let Some(tls) = tls else {
        let interceptor = crate::grpc_auth::interceptor(auth);
        tonic::transport::Server::builder()
            .add_service(AdminServer::with_interceptor(svc, interceptor.clone()))
            .add_service(MessagingServiceServer::with_interceptor(
                messaging,
                interceptor.clone(),
            ))
            .add_service(MqAdminServer::with_interceptor(
                messaging_admin,
                interceptor,
            ))
            .serve(addr)
            .await?;
        return Ok(());
    };
    let mut config = load_tls(&tls)?;
    let mut last_mtime = tls_mtime(&tls);
    loop {
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let mut builder = tonic::transport::Server::builder();
        builder = builder.tls_config(config.clone())?;
        let interceptor = crate::grpc_auth::interceptor(auth.clone());
        let server = builder
            .add_service(AdminServer::with_interceptor(
                svc.clone(),
                interceptor.clone(),
            ))
            .add_service(MessagingServiceServer::with_interceptor(
                messaging.clone(),
                interceptor.clone(),
            ))
            .add_service(MqAdminServer::with_interceptor(
                messaging_admin.clone(),
                interceptor,
            ))
            .serve_with_shutdown(addr, async move {
                let _ = shutdown_rx.await;
            });
        tokio::pin!(server);
        if tls.reload_ms == 0 {
            server.await?;
            return Ok(());
        }
        let interval = tls.reload_ms.max(500);
        loop {
            tokio::select! {
                result = &mut server => {
                    result?;
                    return Ok(());
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(interval)) => {
                    let changed = tls_mtime(&tls);
                    if changed <= last_mtime {
                        continue;
                    }
                    match load_tls(&tls) {
                        Ok(next) => {
                            last_mtime = changed;
                            let _ = shutdown_tx.send(());
                            let _ = server.await;
                            config = next;
                            tracing::info!("grpc tls certificate reloaded");
                            break;
                        }
                        Err(err) => tracing::warn!(%err, "grpc tls reload failed"),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grpc_filter_matches_tags_and_sql() {
        let tagged = "TAGS\u{1}tagA\u{2}region\u{1}east\u{2}";
        let star = messaging::FilterExpression {
            r#type: messaging::FilterType::Tag as i32,
            expression: "*".into(),
        };
        assert!(matches_grpc_filter(Some(&star), tagged));
        let tag = messaging::FilterExpression {
            r#type: messaging::FilterType::Tag as i32,
            expression: "tagA".into(),
        };
        assert!(matches_grpc_filter(Some(&tag), tagged));
        let tags = messaging::FilterExpression {
            r#type: messaging::FilterType::Tag as i32,
            expression: "tagB || tagA".into(),
        };
        assert!(matches_grpc_filter(Some(&tags), tagged));
        let miss = messaging::FilterExpression {
            r#type: messaging::FilterType::Tag as i32,
            expression: "tagB".into(),
        };
        assert!(!matches_grpc_filter(Some(&miss), tagged));
        let sql = messaging::FilterExpression {
            r#type: messaging::FilterType::Sql as i32,
            expression: "region = 'east'".into(),
        };
        assert!(matches_grpc_filter(Some(&sql), tagged));
        assert!(matches_grpc_filter(None, tagged));
    }

    #[test]
    fn client_deadline_budget_parses_grpc_timeout() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("grpc-timeout", "3S".parse().unwrap());
        assert_eq!(
            client_deadline_budget(&metadata),
            Some(std::time::Duration::from_secs(3))
        );
        let mut short = tonic::metadata::MetadataMap::new();
        short.insert("grpc-timeout", "250m".parse().unwrap());
        assert_eq!(
            client_deadline_budget(&short),
            Some(std::time::Duration::from_millis(250))
        );
        let empty = tonic::metadata::MetadataMap::new();
        assert_eq!(client_deadline_budget(&empty), None);
    }

    #[tokio::test]
    async fn grpc_send_pull_roundtrip() {
        let svc = AdminSvc {
            store: Arc::new(BrokerStore::new(4)),
            metrics: Arc::new(Metrics::default()),
        };
        let sent = svc
            .send_message(Request::new(SendMessageRequest {
                topic: "grpc".into(),
                body: b"hello".to_vec(),
                keys: "K1".into(),
                queue_id: 0,
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!sent.msg_id.is_empty());
        assert_eq!(sent.queue_offset, 0);
        let pulled = svc
            .pull_message(Request::new(PullMessageRequest {
                topic: "grpc".into(),
                queue_id: 0,
                offset: 0,
                max: 10,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(pulled.messages.len(), 1);
        assert_eq!(pulled.messages[0].msg_id, sent.msg_id);
        assert_eq!(pulled.next_offset, 0);
    }
}
