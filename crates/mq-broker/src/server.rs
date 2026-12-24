//! Broker request processing: Remoting commands, gRPC-side helpers and admin.
//! Broker 请求处理：Remoting 命令、gRPC 侧辅助逻辑与管理接口。
//!
//! `handle_command` dispatches every inbound request code to the store, the
//! broker-side Raft writer, the transaction/delay machinery or the admin layer.
//! The hot send path writes through Raft in cluster mode and appends directly to
//! CommitLog in single-node mode; both paths then wait for the message to be
//! applied before answering when `MQ_SEND_WAIT_APPLIED` is not `0`.
//! `handle_command` 把每个入站请求码分派到存储、Broker 侧 Raft 写入、事务/延时逻辑
//! 或管理接口。集群模式的发送热路径经 Raft 写入，单机模式直接追加 CommitLog；
//! 在 `MQ_SEND_WAIT_APPLIED` 不为 0 时，两者都会等待消息 apply 后再响应。

use bytes::BytesMut;
use mq_common::{MqError, Result as MqResult};
use mq_protocol::header::{
    EarliestStoreTimeRequest, EarliestStoreTimeResponse, GetMaxOffsetRequest, PullMessageRequest,
    PullMessageResponse, QueryConsumerOffsetRequest, QueryMessageRequest, QueryMessageResponse,
    SearchOffsetRequest, SearchOffsetResponse, SendMessageFields, SendMessageRequest,
    SendMessageResponse,
    ViewMessageRequest,
};
use mq_protocol::message::{new_msg_id, StoredMessage};
use mq_protocol::request_code;
use mq_protocol::response_code;
use mq_protocol::{decode_frame, RemotingCommand};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{timeout, Duration};

use crate::audit::AuditLog;
use crate::connections::ProducerConnections;
use crate::metrics::Metrics;
use crate::store::BrokerStore;
use crate::tc_outbox::{TcOp, TcOutbox};
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedSender;

static RAFT_APPLY_BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_APPLY_MESSAGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_APPLY_MICROS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_APPLY_MAX_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_APPLY_SLOW: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_LEADER_CHANGES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RAFT_LEADER_CURRENT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);

pub fn record_raft_apply(messages: usize, micros: u64) {
    use std::sync::atomic::Ordering;
    RAFT_APPLY_BATCHES.fetch_add(1, Ordering::Relaxed);
    RAFT_APPLY_MESSAGES.fetch_add(messages as u64, Ordering::Relaxed);
    RAFT_APPLY_MICROS.fetch_add(micros, Ordering::Relaxed);
    RAFT_APPLY_MAX_US.fetch_max(micros, Ordering::Relaxed);
    if micros >= 1_000_000 {
        RAFT_APPLY_SLOW.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn record_raft_leader(leader: Option<u64>) {
    use std::sync::atomic::Ordering;
    let next = leader.unwrap_or(u64::MAX);
    let previous = RAFT_LEADER_CURRENT.swap(next, Ordering::Relaxed);
    if previous != next {
        RAFT_LEADER_CHANGES.fetch_add(1, Ordering::Relaxed);
    }
}

pub fn raft_health_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering;
    (
        RAFT_APPLY_MAX_US.load(Ordering::Relaxed),
        RAFT_APPLY_SLOW.load(Ordering::Relaxed),
        RAFT_LEADER_CHANGES.load(Ordering::Relaxed),
    )
}

pub fn raft_apply_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering;
    (
        RAFT_APPLY_BATCHES.load(Ordering::Relaxed),
        RAFT_APPLY_MESSAGES.load(Ordering::Relaxed),
        RAFT_APPLY_MICROS.load(Ordering::Relaxed),
    )
}

/// 4.9.8 `RebalanceLockManager`: `(topic, queueId) -> (clientId, expireAtMs)`.
pub type RebalanceLocks =
    std::sync::Arc<std::sync::Mutex<std::collections::HashMap<(String, i32), (String, i64)>>>;

pub fn new_rebalance_locks() -> RebalanceLocks {
    std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Broker-side lock TTL; 4.9.8 `RebalanceLockManager` keeps a lock for 30s.
fn rebalance_lock_ttl_ms() -> i64 {
    static TTL: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *TTL.get_or_init(|| {
        std::env::var("MQ_LOCK_TIMEOUT_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(30_000)
    })
}

/// Shared auto-leader choice: (leader id, leader DLedger address).
pub type AutoLeader = Arc<std::sync::Mutex<Option<(String, String)>>>;

/// Runtime configuration shared by every connection handler.
/// 每个连接处理任务共享的运行时配置（监听地址、存储、鉴权、TLS、Raft 等）。
#[derive(Clone)]
pub struct BrokerConfig {
    pub listen: SocketAddr,
    pub dledger_append: Option<String>,
    pub dledger_leader_addr: Option<String>,
    pub dledger_leader_id: Option<String>,
    pub dledger_auto_leader: Option<AutoLeader>,
    pub dledger_group: String,
    pub dledger_self_id: String,
    pub store: Arc<BrokerStore>,
    pub store_port: u16,
    pub broker_name: String,
    pub cluster: String,
    pub metrics: Arc<Metrics>,
    pub producers: Arc<ProducerConnections>,
    pub audit: Arc<AuditLog>,
    pub tc: Option<Arc<TcOutbox>>,
    pub tc_client: Option<Arc<crate::tc::TcClient>>,
    pub tc_reconcile_ms: u64,
    pub read_only: Arc<std::sync::atomic::AtomicBool>,
    pub acl_keys: Arc<Vec<String>>,
    pub acl_secrets: Arc<std::collections::HashMap<String, String>>,
    pub acl_policy: Option<Arc<std::sync::RwLock<crate::acl::AclPolicy>>>,
    /// Sidecar file for runtime ACL account changes. 运行期 ACL 账户变更的持久化文件。
    pub acl_runtime_path: Option<std::path::PathBuf>,
    /// 5.5.1 cold-data flow-control configuration (management surface).
    pub cold_data_flow_ctr: Arc<std::sync::RwLock<serde_json::Value>>,
    /// 5.5.1 SET_COMMITLOG_READ_MODE; "memory" or "file".
    pub commitlog_read_mode: Arc<std::sync::RwLock<String>>,
    pub trace: Arc<crate::trace::TraceLog>,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub tls_client_ca: Option<String>,
    pub tls_reload_ms: u64,
    pub raft: Option<Arc<mq_raft::MessageRaft>>,
    /// Optional coalescer that batches plain client writes into one Raft entry.
    pub raft_batcher: Option<tokio::sync::mpsc::Sender<RaftPending>>,
    /// 4.9.8 `brokerRole=SLAVE`: reject writes and redirect pulls.
    pub broker_is_slave: bool,
    /// 4.9.8 `slaveReadEnable`.
    pub slave_read_enable: bool,
    /// `SubscriptionGroupConfig.whichBrokerWhenConsumeSlowly`.
    pub which_broker_when_consume_slowly: i64,
    /// Orderly-consumption batch locks (`LOCK_BATCH_MQ`).
    pub rebalance_locks: RebalanceLocks,
    /// Consumer connections for `NOTIFY_CONSUMER_IDS_CHANGED (40)`.
    pub consumers: Arc<crate::connections::ConsumerConnections>,
    /// Wakes parked gRPC long-poll receives when a message is appended.
    pub delivery_notify: Arc<tokio::sync::Notify>,
    /// 4.9.8 `storeReplyMessageEnable`: keep a copy of 324/325 replies.
    pub store_reply_message: bool,
    /// Wakes the namesrv registration loop after a topic create/delete.
    pub register_kick: Arc<tokio::sync::Notify>,
}

/// One plain SEND waiting to be merged into a batched Raft write.
/// 一条等待合并进批量 Raft 写入的普通 SEND 请求。
pub struct RaftPending {
    pub command: mq_raft::MessageCommand,
    pub reply: tokio::sync::oneshot::Sender<Result<(), String>>,
}

/// Write a message through Raft. Plain sends are coalesced into one
/// `RaftCommand::Batch` entry when the coalescer is running, which lets a single
/// log fsync cover many client messages; delayed and transactional commands keep
/// their per-command path.
/// 通过 Raft 写入消息。开启合并器时，普通 SEND 会合并为一个
/// `RaftCommand::Batch`，让一次日志 fsync 覆盖多条客户端消息；延时/事务命令仍走
/// 单条路径。
pub async fn raft_write(
    config: &BrokerConfig,
    command: mq_raft::MessageCommand,
) -> Result<(), MqError> {
    let plain = command.deliver_at_ms.is_none() && command.tx_kind.is_none();
    if plain {
        if let Some(batcher) = &config.raft_batcher {
            let (reply, reply_rx) = tokio::sync::oneshot::channel();
            if batcher
                .send(RaftPending {
                    command: command.clone(),
                    reply,
                })
                .await
                .is_ok()
            {
                if let Ok(result) = reply_rx.await {
                    return result.map_err(MqError::Store);
                }
            }
        }
    }
    match &config.raft {
        Some(raft) => raft.write(command).await.map_err(MqError::Store),
        None => Ok(()),
    }
}

/// Broker→client requests waiting for the matching response (307 proxy).
static PENDING_CLIENT_REQUESTS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<i32, tokio::sync::oneshot::Sender<RemotingCommand>>>,
> = std::sync::OnceLock::new();
/// Broker KV configuration: (namespace, key) -> value.
static BROKER_KV: std::sync::OnceLock<std::sync::Mutex<HashMap<(String, String), String>>> =
    std::sync::OnceLock::new();

/// (total, free) bytes of the filesystem that holds the store root.
#[cfg(unix)]
fn disk_space(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::ffi::CString;
    let path = CString::new(path.to_string_lossy().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(path.as_ptr(), &mut stat) } != 0 {
        return None;
    }
    Some((
        stat.f_blocks as u64 * stat.f_frsize as u64,
        stat.f_bfree as u64 * stat.f_frsize as u64,
    ))
}

#[cfg(not(unix))]
fn disk_space(_path: &std::path::Path) -> Option<(u64, u64)> {
    None
}

fn disk_used_ratio(path: &std::path::Path) -> Option<f64> {
    let (total, free) = disk_space(path)?;
    if total == 0 {
        None
    } else {
        Some(1.0 - free as f64 / total as f64)
    }
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1}{}", UNITS[unit])
}

/// Runtime broker-config overrides accepted by UPDATE_BROKER_CONFIG (25).
static BROKER_CONFIG_OVERRIDES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::BTreeMap<String, String>>,
> = std::sync::OnceLock::new();

fn broker_config_overrides() -> &'static std::sync::Mutex<std::collections::BTreeMap<String, String>>
{
    BROKER_CONFIG_OVERRIDES.get_or_init(|| std::sync::Mutex::new(std::collections::BTreeMap::new()))
}

/// Load persisted broker KV entries from `<store root>/broker-kv.json`.
pub fn load_broker_kv(root: &std::path::Path) {
    let path = root.join("broker-kv.json");
    let Ok(text) = std::fs::read_to_string(&path) else {
        return;
    };
    let Ok(entries) = serde_json::from_str::<Vec<(String, String, String)>>(&text) else {
        tracing::warn!(path = %path.display(), "cannot parse broker kv file");
        return;
    };
    let mut map = broker_kv().lock().unwrap();
    for (namespace, key, value) in entries {
        map.insert((namespace, key), value);
    }
}

fn save_runtime_acl(root: &std::path::Path, policy: &std::sync::RwLock<crate::acl::AclPolicy>) {
    let accounts = policy.read().unwrap().runtime_snapshot();
    let path = root.join("acl-runtime.json");
    match serde_json::to_vec(&accounts) {
        Ok(payload) => {
            if let Err(err) = std::fs::write(&path, payload) {
                tracing::warn!(path = %path.display(), %err, "cannot persist runtime acl");
            }
        }
        Err(err) => tracing::warn!(%err, "cannot encode runtime acl"),
    }
}

/// Snapshot of the runtime config overrides (for the admin `/config` route).
pub fn broker_config_overrides_snapshot() -> std::collections::BTreeMap<String, String> {
    broker_config_overrides().lock().unwrap().clone()
}

/// Persist the broker KV table so PUT/DELETE survive a restart.
pub(crate) fn save_broker_kv(root: &std::path::Path) {
    let entries: Vec<(String, String, String)> = broker_kv()
        .lock()
        .unwrap()
        .iter()
        .map(|((namespace, key), value)| (namespace.clone(), key.clone(), value.clone()))
        .collect();
    let path = root.join("broker-kv.json");
    match serde_json::to_vec(&entries) {
        Ok(payload) => {
            if let Err(err) = std::fs::write(&path, payload) {
                tracing::warn!(path = %path.display(), %err, "cannot persist broker kv");
            }
        }
        Err(err) => tracing::warn!(%err, "cannot encode broker kv"),
    }
}

/// Number of broker KV entries (for the metrics gauge).
pub fn broker_kv_count() -> u64 {
    broker_kv().lock().unwrap().len() as u64
}

fn broker_kv() -> &'static std::sync::Mutex<HashMap<(String, String), String>> {
    BROKER_KV.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

static CLIENT_REQUEST_OPAQUE: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(1);

/// Cached `MQ_SLOW_SEND_LOG_MS` (microseconds); read once per process so the
/// default-off path costs no environment lookup per request.
fn slow_send_threshold_us() -> u64 {
    static THRESHOLD_US: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *THRESHOLD_US.get_or_init(|| {
        std::env::var("MQ_SLOW_SEND_LOG_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(|millis| millis.saturating_mul(1000))
            .unwrap_or(0)
    })
}

/// Opt-in SEND tail logging: `MQ_SLOW_SEND_LOG_MS=<n>` logs a warning with the
/// per-phase microseconds for requests slower than `n` milliseconds.
fn log_slow_send(
    total_us: u64,
    topic: &str,
    queue_id: i32,
    parse_us: u64,
    append_us: u64,
    post_us: u64,
) {
    let threshold_us = slow_send_threshold_us();
    if threshold_us == 0 || total_us < threshold_us {
        return;
    }
    tracing::warn!(
        topic,
        queue_id,
        total_us,
        parse_us,
        append_us,
        post_us,
        "slow send"
    );
}

fn pending_client_requests(
) -> &'static std::sync::Mutex<HashMap<i32, tokio::sync::oneshot::Sender<RemotingCommand>>> {
    PENDING_CLIENT_REQUESTS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

static GET_NUMS: std::sync::OnceLock<std::sync::Mutex<HashMap<String, u64>>> =
    std::sync::OnceLock::new();
static GET_BYTES: std::sync::OnceLock<std::sync::Mutex<HashMap<String, u64>>> =
    std::sync::OnceLock::new();

static CONSUMED: std::sync::OnceLock<std::sync::Mutex<HashMap<(String, String), u64>>> =
    std::sync::OnceLock::new();
static CONSUME_MS: std::sync::OnceLock<std::sync::Mutex<HashMap<(String, String), u64>>> =
    std::sync::OnceLock::new();

/// 60-second sliding windows backing the 315/317 minute statistics.
const STATS_WINDOW: std::time::Duration = std::time::Duration::from_secs(60);
const PRODUCE_BUCKETS: usize = 60;

/// Lock-free per-topic second buckets (epoch_sec in high 32 bits, value in low
/// 32 bits) covering the same 60-second stats window. Removes the global stats
/// mutex, per-send allocation and queue node from the SEND hot path.
struct ProduceStats {
    counts: [std::sync::atomic::AtomicU64; PRODUCE_BUCKETS],
    latency_ms: [std::sync::atomic::AtomicU64; PRODUCE_BUCKETS],
}

impl ProduceStats {
    fn new() -> Self {
        Self {
            counts: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            latency_ms: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
        }
    }

    fn add_bucket(slot: &std::sync::atomic::AtomicU64, sec: u64, delta: u64) {
        use std::sync::atomic::Ordering;
        loop {
            let current = slot.load(Ordering::Relaxed);
            let current_sec = current >> 32;
            let next = if current_sec == sec {
                (sec << 32) | ((current & 0xffff_ffff) + delta)
            } else if current_sec > sec || current_sec + PRODUCE_BUCKETS as u64 <= sec {
                (sec << 32) | delta
            } else {
                return;
            };
            if slot
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }

    fn add(&self, sec: u64, ms: u64) {
        let idx = (sec as usize) % PRODUCE_BUCKETS;
        Self::add_bucket(&self.counts[idx], sec, 1);
        if ms != 0 {
            Self::add_bucket(&self.latency_ms[idx], sec, ms);
        }
    }

    fn totals(&self, now_sec: u64) -> (u64, u64) {
        use std::sync::atomic::Ordering;
        let mut count = 0u64;
        let mut ms = 0u64;
        for i in 0..PRODUCE_BUCKETS {
            let c = self.counts[i].load(Ordering::Relaxed);
            let sec = c >> 32;
            if sec <= now_sec && now_sec - sec < PRODUCE_BUCKETS as u64 {
                count += c & 0xffff_ffff;
            }
            let l = self.latency_ms[i].load(Ordering::Relaxed);
            let sec = l >> 32;
            if sec <= now_sec && now_sec - sec < PRODUCE_BUCKETS as u64 {
                ms += l & 0xffff_ffff;
            }
        }
        (count, ms)
    }
}

type ProduceWindowMap = HashMap<String, Arc<ProduceStats>>;
static PRODUCED_WINDOW: std::sync::OnceLock<parking_lot::RwLock<ProduceWindowMap>> =
    std::sync::OnceLock::new();
thread_local! {
    static LAST_PRODUCE_STATS: std::cell::RefCell<Option<(String, Arc<ProduceStats>)>> =
        const { std::cell::RefCell::new(None) };
}
type ConsumeWindow =
    HashMap<(String, String), std::collections::VecDeque<(std::time::Instant, u64)>>;
static CONSUMED_WINDOW: std::sync::OnceLock<std::sync::Mutex<ConsumeWindow>> =
    std::sync::OnceLock::new();

fn window_totals(map: &parking_lot::RwLock<ProduceWindowMap>, key: &str) -> (u64, u64) {
    let Some(stats) = map.read().get(key).cloned() else {
        return (0, 0);
    };
    stats.totals(mq_common::now_ms() as u64 / 1000)
}

fn window_consumed(group: &str, topic: &str) -> (u64, u64) {
    let map = CONSUMED_WINDOW.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut map = map.lock().unwrap();
    let Some(queue) = map.get_mut(&(group.to_string(), topic.to_string())) else {
        return (0, 0);
    };
    let now = std::time::Instant::now();
    while queue
        .front()
        .is_some_and(|(at, _)| now.duration_since(*at) > STATS_WINDOW)
    {
        queue.pop_front();
    }
    queue
        .iter()
        .fold((0u64, 0u64), |(count, ms), (_, latency)| {
            (count + 1, ms + latency)
        })
}

fn record_produce_latency(topic: &str, ms: u64) {
    let cached = LAST_PRODUCE_STATS.with(|cell| {
        let cache = cell.borrow();
        cache
            .as_ref()
            .filter(|(name, _)| name == topic)
            .map(|(_, stats)| Arc::clone(stats))
    });
    let stats = if let Some(stats) = cached {
        stats
    } else {
        let map = PRODUCED_WINDOW.get_or_init(|| parking_lot::RwLock::new(HashMap::new()));
        let existing = map.read().get(topic).cloned();
        let stats = existing.unwrap_or_else(|| {
            let mut guard = map.write();
            let stats = guard
                .entry(topic.to_string())
                .or_insert_with(|| Arc::new(ProduceStats::new()));
            Arc::clone(stats)
        });
        LAST_PRODUCE_STATS.with(|cell| {
            *cell.borrow_mut() = Some((topic.to_string(), Arc::clone(&stats)));
        });
        stats
    };
    stats.add(mq_common::now_ms() as u64 / 1000, ms);
}

fn record_consume_latency(group: &str, topic: &str, ms: u64) {
    let map = CONSUME_MS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    *map.lock()
        .unwrap()
        .entry((group.to_string(), topic.to_string()))
        .or_insert(0) += ms;
    let map = CONSUMED_WINDOW.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut map = map.lock().unwrap();
    let queue = map
        .entry((group.to_string(), topic.to_string()))
        .or_default();
    let now = std::time::Instant::now();
    queue.push_back((now, ms));
    while queue
        .front()
        .is_some_and(|(at, _)| now.duration_since(*at) > STATS_WINDOW)
    {
        queue.pop_front();
    }
}

fn record_topic_get(topic: &str, count: usize, bytes: u64) {
    let nums = GET_NUMS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    *nums.lock().unwrap().entry(topic.to_string()).or_insert(0) += count as u64;
    let sizes = GET_BYTES.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    *sizes.lock().unwrap().entry(topic.to_string()).or_insert(0) += bytes;
}

fn record_consumed(group: &str, topic: &str, count: usize) {
    let map = CONSUMED.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    *map.lock()
        .unwrap()
        .entry((group.to_string(), topic.to_string()))
        .or_insert(0) += count as u64;
}

static INFLIGHT_SENDS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static INFLIGHT_LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

/// Long-polling ceiling for PULL_MESSAGE suspensions. RocketMQ's push consumer
/// sends `suspendTimeoutMillis=15000`; the broker's `longPollingEnable` allows
/// it. The cap is env-tunable so tests can keep it short.
static LONG_POLL_MAX_MS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

fn long_poll_max_ms() -> u64 {
    *LONG_POLL_MAX_MS.get_or_init(|| {
        std::env::var("MQ_LONG_POLL_MAX_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(15_000)
    })
}

/// `suggestWhichBrokerId` for a pull: with `slaveReadEnable` and a backlog,
/// redirect to the slow-consumer broker; otherwise stay on this broker (0).
/// 4.9.8 records every offset correction as a message on
/// RMQ_SYS_OFFSET_MOVED_EVENT so operators can audit group offset resets.
fn record_offset_moved_event(
    config: &BrokerConfig,
    group: &str,
    topic: &str,
    queue_id: i32,
    offset_request: i64,
    offset_new: i64,
) {
    let body = serde_json::json!({
        "consumerGroup": group,
        "messageQueue": {
            "topic": topic,
            "brokerName": config.broker_name,
            "queueId": queue_id,
        },
        "offsetRequest": offset_request,
        "offsetNew": offset_new,
    });
    let properties = format!("KEYS\u{1}{group}\u{2}TAGS\u{1}{group}\u{2}");
    let now = mq_common::now_ms();
    let message = StoredMessage {
        msg_id: new_msg_id(),
        topic: "RMQ_SYS_OFFSET_MOVED_EVENT".to_string(),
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
        store_port: config.store_port,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: bytes::Bytes::from(body.to_string()),
        properties,
    };
    if let Err(err) = config.store.append(message) {
        tracing::warn!(%err, "failed to record offset moved event");
    }
}

fn pull_suggest_broker_id(
    next_begin: i64,
    max_offset: i64,
    slave_read_enable: bool,
    which_broker_when_consume_slowly: i64,
) -> i64 {
    if slave_read_enable && max_offset > next_begin {
        which_broker_when_consume_slowly
    } else {
        0
    }
}

/// Clamp the client's requested suspension to `[1, max]` milliseconds.
fn poll_wait_ms(requested: i64, max: u64) -> u64 {
    let max = max.min(i64::MAX as u64).max(1) as i64;
    requested.clamp(1, max) as u64
}

/// Response code for a pull: `PULL_RETRY_IMMEDIATELY(20)` when messages were
/// read but the subscription (Tag/SQL92) filtered all of them out
/// (`NO_MATCHED_MESSAGE` upstream), otherwise `SUCCESS`/`PULL_NOT_FOUND`.
fn pull_result_code(raw_len: usize, matched: usize) -> i32 {
    if matched > 0 {
        response_code::SUCCESS
    } else if raw_len > 0 {
        response_code::PULL_RETRY_IMMEDIATELY
    } else {
        response_code::PULL_NOT_FOUND
    }
}

struct InflightGuard {
    counted: bool,
}

impl InflightGuard {
    fn acquire() -> Option<Self> {
        let limit = *INFLIGHT_LIMIT.get_or_init(|| {
            std::env::var("MQ_MAX_INFLIGHT_SENDS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0)
        });
        if limit == 0 {
            return Some(Self { counted: false });
        }
        let current = INFLIGHT_SENDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if current >= limit {
            INFLIGHT_SENDS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        Some(Self { counted: true })
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.counted {
            INFLIGHT_SENDS.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// Apply TC decisions to locally pending half messages.
///
/// TC is the decision source: `committed` makes the half visible, `rolled_back`
/// drops it. `prepared`/unknown are left untouched for a later pass.
pub async fn reconcile_once(
    store: &Arc<BrokerStore>,
    tc: &crate::tc::TcClient,
    audit: &AuditLog,
) -> usize {
    let mut applied = 0;
    for half in store.pending_half() {
        let Some(status) = tc.status(&half.tx_id).await else {
            continue;
        };
        match status.as_str() {
            "committed" => {
                if let Ok(Some(msg)) = store.commit_half(&half.tx_id, &half.tx_id) {
                    audit.write(
                        "tx.reconcile_commit",
                        serde_json::json!({ "tx_id": half.tx_id, "msg_id": msg.msg_id }),
                    );
                    applied += 1;
                }
            }
            "rolled_back" if store.rollback_half(&half.tx_id, &half.tx_id) => {
                audit.write(
                    "tx.reconcile_rollback",
                    serde_json::json!({ "tx_id": half.tx_id }),
                );
                applied += 1;
            }
            _ => {}
        }
    }
    applied
}

/// ACL 2.0 policy file (`MQ_ACL2_FILE`), loaded once; None when unset/invalid.
/// ACL 2.0 策略文件（`MQ_ACL2_FILE`），仅加载一次；未配置/非法时为 None。
fn acl2_policy() -> Option<&'static mq_auth::Acl2Policy> {
    static POLICY: std::sync::OnceLock<Option<mq_auth::Acl2Policy>> = std::sync::OnceLock::new();
    POLICY
        .get_or_init(|| {
            let path = std::env::var("MQ_ACL2_FILE").ok()?;
            match mq_auth::Acl2Policy::load(&path) {
                Ok(policy) => {
                    tracing::info!(path = %path, subjects = policy.subjects(), "ACL 2.0 policies loaded");
                    Some(policy)
                }
                Err(err) => {
                    tracing::warn!(path = %path, %err, "cannot load ACL 2.0 policies");
                    None
                }
            }
        })
        .as_ref()
}

/// Map a publish/subscribe request code to its ACL 2.0 action and topic.
/// 把发布/订阅请求码映射为 ACL 2.0 动作与 topic。
fn acl2_target(
    code: i32,
    ext: Option<&std::collections::BTreeMap<String, String>>,
) -> Option<(mq_auth::Action, &str)> {
    use mq_auth::Action;
    let fields = ext?;
    let topic = fields.get("b").or_else(|| fields.get("topic"))?.as_str();
    let action = match code {
        request_code::SEND_MESSAGE
        | request_code::SEND_MESSAGE_V2
        | request_code::SEND_BATCH_MESSAGE => Action::Publish,
        request_code::PULL_MESSAGE
        | request_code::LITE_PULL_MESSAGE
        | request_code::POP_MESSAGE
        | request_code::POP_LITE_MESSAGE
        | request_code::ACK_MESSAGE => Action::Subscribe,
        _ => return None,
    };
    Some((action, topic))
}

/// Append commitlog bytes through the broker's DLedger endpoint (blocking).
fn dledger_append_rpc(
    addr: &str,
    group: &str,
    self_id: &str,
    payload: &[u8],
) -> std::result::Result<(), String> {
    use base64::Engine;
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr).map_err(|err| err.to_string())?;
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .ok();
    let mut request = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 1);
    let body = serde_json::json!({
        "group": group,
        "localId": self_id,
        "remoteId": self_id,
        "term": 1,
        "body": base64::engine::general_purpose::STANDARD.encode(payload),
    });
    request.body = serde_json::to_vec(&body)
        .map_err(|err| err.to_string())?
        .into();
    stream
        .write_all(&request.encode().map_err(|err| err.to_string())?)
        .map_err(|err| err.to_string())?;
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let read = stream.read(&mut chunk).map_err(|err| err.to_string())?;
        if read == 0 {
            return Err("DLedger endpoint closed".to_string());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buffer) {
            let response = RemotingCommand::decode(frame).map_err(|err| err.to_string())?;
            let reply: serde_json::Value =
                serde_json::from_slice(&response.body).unwrap_or_default();
            return if reply["code"] == 200 {
                Ok(())
            } else {
                Err(format!("DLedger APPEND failed at {addr}: {reply}"))
            };
        }
    }
}

pub async fn run(config: BrokerConfig) -> std::io::Result<()> {
    if mtls_auth_enabled() && config.acl_policy.is_none() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "MQ_ACL2_MTLS requires an ACL 1.x account file for admin gating",
        ));
    }

    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    // Build the listener through TcpSocket so the accept backlog and address
    // reuse can be tuned: the default backlog (1024) is easy to overflow during
    // benchmark bursts and on restarts.
    let listener = {
        let socket = if config.listen.is_ipv4() {
            tokio::net::TcpSocket::new_v4()?
        } else {
            tokio::net::TcpSocket::new_v6()?
        };
        socket.set_reuseaddr(true)?;
        // Linux inherits socket buffer sizes from the listening socket, so these
        // knobs also size the accepted connections. Left to the kernel unless
        // explicitly configured.
        if let Some(bytes) = socket_buffer("MQ_SOCKET_SNDBUF") {
            socket.set_send_buffer_size(bytes)?;
        }
        if let Some(bytes) = socket_buffer("MQ_SOCKET_RCVBUF") {
            socket.set_recv_buffer_size(bytes)?;
        }
        socket.bind(config.listen)?;
        socket.listen(4096)?
    };
    let tls_state = Arc::new(std::sync::RwLock::new(build_tls_acceptor(&config)?));
    // Background POP lease reviver: expired leases are retried or moved to DLQ
    // even when no POP request arrives. MQ_POP_REVIVE_INTERVAL_MS=0 disables it.
    // 后台 POP 租约回收：即使没有 POP 请求到达，过期租约也会重试或进入 DLQ；
    // MQ_POP_REVIVE_INTERVAL_MS=0 可关闭。
    let revive_interval_ms = std::env::var("MQ_POP_REVIVE_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(1_000);
    // Optional automatic tiered eviction: only when explicitly allowed and a
    // minimum age is configured, so fresh segments are never removed by default.
    // 可选自动分层淘汰：仅在显式允许并配置最小年龄时启用，默认不删除新段。
    let tiered_evict_ms = std::env::var("MQ_TIERED_AUTO_EVICT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let tiered_evict_allowed = matches!(
        std::env::var("MQ_TIERED_ALLOW_EVICT").as_deref(),
        Ok("1") | Ok("true")
    );
    if tiered_evict_ms > 0 && tiered_evict_allowed {
        let store_root = config.store.root().display().to_string();
        let cold_data_flow_ctr = std::sync::Arc::clone(&config.cold_data_flow_ctr);
        tokio::spawn(async move {
            let interval = std::time::Duration::from_millis(tiered_evict_ms);
            loop {
                tokio::time::sleep(interval).await;
                let root = store_root.clone();
                let cold_data = std::sync::Arc::clone(&cold_data_flow_ctr);
                let limit = cold_data
                    .read()
                    .unwrap()
                    .get("evictMaxBytesPerRound")
                    .and_then(|value| value.as_u64());
                let _ = tokio::task::spawn_blocking(move || {
                    if let Err(err) = crate::admin::tiered_evict_with_limit(&root, limit) {
                        tracing::warn!(%err, "automatic tiered eviction failed");
                    }
                })
                .await;
            }
        });
    }
    // Optional periodic CQ compaction: drop dangling CQ tails after crashes.
    // MQ_CQ_COMPACT_MS=0 disables. 可选 CQ 周期压缩：清理崩溃后的悬空尾部。
    let cq_compact_ms = std::env::var("MQ_CQ_COMPACT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if cq_compact_ms > 0 {
        let store = Arc::clone(&config.store);
        tokio::spawn(async move {
            let interval = std::time::Duration::from_millis(cq_compact_ms);
            loop {
                tokio::time::sleep(interval).await;
                let store = Arc::clone(&store);
                let _ = tokio::task::spawn_blocking(move || match store.compact_all_cqs() {
                    Ok(removed) if removed > 0 => {
                        tracing::info!(removed, "consume queues compacted");
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!(%err, "consume queue compaction failed"),
                })
                .await;
            }
        });
    }
    // Optional controller heartbeat so an external mq-controller can expire a
    // dead broker. MQ_CONTROLLER_HEARTBEAT_MS=0 disables.
    let controller_heartbeat_ms = std::env::var("MQ_CONTROLLER_HEARTBEAT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if controller_heartbeat_ms > 0 {
        if let Ok(base) = std::env::var("MQ_CONTROLLER_HTTP") {
            let cluster = config.cluster.clone();
            let broker = format!("{}:{}", config.listen.ip(), config.listen.port());
            tokio::spawn(async move {
                let interval = std::time::Duration::from_millis(controller_heartbeat_ms);
                loop {
                    tokio::time::sleep(interval).await;
                    let body =
                        serde_json::json!({"cluster": cluster.clone(), "broker": broker.clone()})
                            .to_string();
                    let base = base.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = crate::admin::controller_http(&base, "POST", "/heartbeat", &body);
                    })
                    .await;
                }
            });
        }
    }
    // Optional RocksDB timer timeline for E_T=R.
    #[cfg(feature = "rocksdb")]
    if matches!(
        std::env::var("MQ_TIMER_ROCKSDB_ENABLE").as_deref(),
        Ok("1") | Ok("true")
    ) {
        if let Err(err) = crate::store::enable_timer_timeline(config.store.root()) {
            tracing::warn!(%err, "cannot open RocksDB timer timeline");
        } else {
            *timer_engine().lock().expect("timer engine lock") = "R".to_string();
        }
    }

    // Optional Remoting controller registration (5.5.1 1003). Retries so a
    // restarted controller gets the broker back. 可选 Remoting controller 注册。
    if let Ok(controller) = std::env::var("MQ_CONTROLLER_REMOTING") {
        let cluster = config.cluster.clone();
        let broker_name = config.broker_name.clone();
        tokio::spawn(async move {
            loop {
                let controller = controller.clone();
                let cluster = cluster.clone();
                let broker_name = broker_name.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    register_with_remoting_controller(&controller, &cluster, &broker_name)
                })
                .await;
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    // Optional automatic tiered offload: copy closed segments periodically.
    // Eviction stays an explicit admin action. MQ_TIERED_AUTO_OFFLOAD_MS=0 disables.
    // 可选自动分层下沉：周期性复制已关闭段；淘汰仍由管理端显式触发。
    let tiered_offload_ms = std::env::var("MQ_TIERED_AUTO_OFFLOAD_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if tiered_offload_ms > 0 {
        let store_root = config.store.root().display().to_string();
        let cold_data_flow_ctr = std::sync::Arc::clone(&config.cold_data_flow_ctr);
        tokio::spawn(async move {
            let interval = std::time::Duration::from_millis(tiered_offload_ms);
            loop {
                tokio::time::sleep(interval).await;
                let root = store_root.clone();
                let cold_data = std::sync::Arc::clone(&cold_data_flow_ctr);
                let limit = cold_data
                    .read()
                    .unwrap()
                    .get("offloadMaxBytesPerRound")
                    .and_then(|value| value.as_u64());
                let _ = tokio::task::spawn_blocking(move || {
                    if let Err(err) = crate::admin::tiered_offload_with_limit(&root, limit) {
                        tracing::warn!(%err, "automatic tiered offload failed");
                    }
                })
                .await;
            }
        });
    }
    if revive_interval_ms > 0 {
        let store = Arc::clone(&config.store);
        tokio::spawn(async move {
            let interval = std::time::Duration::from_millis(revive_interval_ms);
            loop {
                tokio::time::sleep(interval).await;
                revive_pop_leases(&store, std::time::Instant::now());
            }
        });
    }
    if config.tls_reload_ms > 0 {
        if let (Some(cert), Some(key)) = (config.tls_cert.clone(), config.tls_key.clone()) {
            let state = Arc::clone(&tls_state);
            let ca = config.tls_client_ca.clone();
            let interval = config.tls_reload_ms.max(500);
            std::thread::spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_millis(interval));
                match build_tls_acceptor_paths(&cert, &key, ca.as_deref()) {
                    Ok(acceptor) => {
                        if let Ok(mut guard) = state.write() {
                            *guard = Some(acceptor);
                            tracing::info!("tls certificate reloaded");
                        }
                    }
                    Err(err) => tracing::warn!(%err, "tls certificate reload failed"),
                }
            });
        }
    }
    let config = Arc::new(config);
    if let (Some(tc), true) = (config.tc_client.clone(), config.tc_reconcile_ms > 0) {
        let store = Arc::clone(&config.store);
        let audit = Arc::clone(&config.audit);
        let interval = config.tc_reconcile_ms;
        tokio::spawn(async move {
            loop {
                let applied = reconcile_once(&store, &tc, &audit).await;
                if applied > 0 {
                    tracing::info!(applied, "tc reconciliation applied");
                }
                tokio::time::sleep(std::time::Duration::from_millis(interval)).await;
            }
        });
    }
    tracing::info!(listen = %config.listen, "mq-broker listening");
    loop {
        let (stream, peer) = listener.accept().await?;
        // Pipelined request/response traffic suffers badly from Nagle: a small
        // response can wait for an ACK before the next one is flushed.
        let _ = stream.set_nodelay(true);
        let config = Arc::clone(&config);
        let tls = tls_state.read().ok().and_then(|guard| guard.clone());
        tokio::spawn(async move {
            let result = if let Some(acceptor) = tls {
                match acceptor.accept(stream).await {
                    Ok(stream) => {
                        let principal = if mtls_auth_enabled() {
                            stream
                                .get_ref()
                                .1
                                .peer_certificates()
                                .and_then(|certs| certs.first())
                                .map(|cert| format!("mtls:{}", cert_fingerprint(cert.as_ref())))
                        } else {
                            None
                        };
                        handle_connection(stream, config, peer, principal).await
                    }
                    Err(err) => {
                        tracing::warn!(%peer, error = %err, "tls handshake failed");
                        return;
                    }
                }
            } else {
                handle_connection(stream, config, peer, None).await
            };
            if let Err(err) = result {
                tracing::warn!(%peer, error = %err, "broker connection closed");
            }
        });
    }
}

pub fn spawn_leader_lease(
    tc_urls: Vec<String>,
    candidate: String,
    read_only: Arc<std::sync::atomic::AtomicBool>,
    ttl_ms: u64,
    route_admin: Option<(String, String)>,
) {
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        let mut failures = 0u32;
        let mut was_holder = false;
        loop {
            let mut holder: Option<String> = None;
            for base in &tc_urls {
                let addr = base
                    .trim_start_matches("http://")
                    .trim_start_matches("https://")
                    .trim_end_matches('/');
                let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
                    continue;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_millis(1500)));
                let req = format!(
                    "GET /lease?candidate={candidate}&ttl_ms={ttl_ms} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
                );
                if stream.write_all(req.as_bytes()).is_err() {
                    continue;
                }
                let mut buf = [0u8; 1024];
                let Ok(n) = stream.read(&mut buf) else {
                    continue;
                };
                let text = String::from_utf8_lossy(&buf[..n]);
                if let Some(start) = text.find("\"holder\":\"") {
                    let rest = &text[start + "\"holder\":\"".len()..];
                    if let Some(end) = rest.find('"') {
                        holder = Some(rest[..end].to_string());
                        break;
                    }
                }
            }
            match holder {
                Some(holder) => {
                    failures = 0;
                    let is_holder = holder == candidate;
                    read_only.store(!is_holder, Ordering::Relaxed);
                    if is_holder && !was_holder {
                        if let Some((admin, advertise)) = &route_admin {
                            let addr = admin.trim_start_matches("http://").trim_end_matches('/');
                            if let Ok(mut stream) = std::net::TcpStream::connect(addr) {
                                let _ = stream.set_write_timeout(Some(Duration::from_millis(1500)));
                                let req = format!(
                                    "POST /broker/{advertise} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                );
                                let _ = stream.write_all(req.as_bytes());
                                tracing::info!(%advertise, "published leader route to namesrv");
                            }
                        }
                    }
                    was_holder = is_holder;
                    tracing::debug!(%holder, %candidate, is_holder, "leader lease refreshed");
                }
                None => {
                    failures += 1;
                    if failures >= 3 {
                        read_only.store(true, Ordering::Relaxed);
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(ttl_ms / 2));
        }
    });
}

pub fn spawn_raft_route(raft: Arc<mq_raft::MessageRaft>, admin: String, advertise: String) {
    std::thread::spawn(move || {
        use std::io::Write;
        let addr = admin
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let mut was_leader = false;
        loop {
            let leader = raft.is_leader();
            if leader {
                if let Ok(mut stream) = std::net::TcpStream::connect(&addr) {
                    let _ = stream.set_write_timeout(Some(Duration::from_millis(1500)));
                    let req = format!(
                        "POST /broker/{advertise} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(req.as_bytes());
                    if !was_leader {
                        tracing::info!(%advertise, "published raft leader route");
                    }
                }
            }
            was_leader = leader;
            std::thread::sleep(Duration::from_millis(500));
        }
    });
}

/// mTLS authentication is opt-in: MQ_ACL2_MTLS=1 makes a verified client
/// certificate the ACL2 subject ("mtls:<sha256 DER>") instead of AccessKey/HMAC.
/// mTLS 认证需显式开启：MQ_ACL2_MTLS=1 时以客户端证书指纹作为 ACL2 主体。
fn mtls_auth_enabled() -> bool {
    matches!(
        std::env::var("MQ_ACL2_MTLS").as_deref(),
        Ok("1") | Ok("true")
    )
}

fn cert_fingerprint(cert: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(cert);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn build_tls_acceptor(config: &BrokerConfig) -> std::io::Result<Option<tokio_rustls::TlsAcceptor>> {
    let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) else {
        return Ok(None);
    };
    build_tls_acceptor_paths(cert, key, config.tls_client_ca.as_deref()).map(Some)
}

fn build_tls_acceptor_paths(
    cert: &str,
    key: &str,
    client_ca: Option<&str>,
) -> std::io::Result<tokio_rustls::TlsAcceptor> {
    let mut cert_reader = std::io::BufReader::new(std::fs::File::open(cert)?);
    let certs = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut key_reader = std::io::BufReader::new(std::fs::File::open(key)?);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "missing private key")
        })?;
    let builder = tokio_rustls::rustls::ServerConfig::builder();
    let builder = if let Some(ca) = client_ca {
        let mut ca_reader = std::io::BufReader::new(std::fs::File::open(ca)?);
        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca_reader) {
            roots
                .add(cert.map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        }
        let verifier = tokio_rustls::rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let server = builder
        .with_single_cert(certs, key)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(server)))
}

/// Release every `LOCK_BATCH_MQ` lock held by `client_id`.
fn release_client_locks(config: &BrokerConfig, client_id: &str) {
    let mut locks = config.rebalance_locks.lock().unwrap();
    let before = locks.len();
    locks.retain(|_, (holder, _)| holder != client_id);
    let released = before - locks.len();
    if released > 0 {
        tracing::info!(client_id, released, "released rebalance locks");
    }
}

/// Turn a failed command into a normal response instead of closing the socket:
/// 4.9.8 clients only learn about a rejected request from the response, and a
/// dropped connection makes them wait for their request timeout.
fn command_error_response(err: mq_common::MqError, opaque: i32) -> RemotingCommand {
    let code = match &err {
        mq_common::MqError::Invalid(_) | mq_common::MqError::Protocol(_) => {
            response_code::MESSAGE_ILLEGAL
        }
        mq_common::MqError::NotFound(_) => response_code::QUERY_NOT_FOUND,
        _ => response_code::SYSTEM_ERROR,
    };
    tracing::warn!(opaque, code, error = %err, "command failed, answering with an error");
    RemotingCommand::response(code, opaque).with_remark(err.to_string())
}

/// A consumer connection closed without UNREGISTER_CLIENT: drop its entries and
/// tell the rest of each group that a rebalance is due.
fn cleanup_consumer_connection(
    config: &BrokerConfig,
    sender: &tokio::sync::mpsc::UnboundedSender<RemotingCommand>,
) {
    for (group, client_id) in config.consumers.remove_sender(sender) {
        release_client_locks(config, &client_id);
        let mut notify = RemotingCommand::request(request_code::NOTIFY_CONSUMER_IDS_CHANGED, 0);
        notify.put_ext("consumerGroup", &group);
        for other in config.consumers.others(&group, &client_id) {
            let _ = other.send(notify.clone());
        }
        tracing::info!(group, client_id, "consumer ids changed (disconnect)");
    }
}

async fn handle_connection<S>(
    stream: S,
    config: Arc<BrokerConfig>,
    peer: SocketAddr,
    principal: Option<String>,
) -> std::io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut read_half, mut write_half) = tokio::io::split(stream);
    let (tx, mut rx) = mpsc::unbounded_channel::<RemotingCommand>();
    let writer = tokio::spawn(async move {
        while let Some(cmd) = rx.recv().await {
            match cmd.encode() {
                Ok(bytes) => {
                    if write_half.write_all(&bytes).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });

    let mut buf = BytesMut::with_capacity(16 * 1024);
    loop {
        let n = match read_half.read_buf(&mut buf).await {
            Ok(n) => n,
            Err(err) => {
                cleanup_consumer_connection(&config, &tx);
                writer.abort();
                return Err(err);
            }
        };
        if n == 0 {
            cleanup_consumer_connection(&config, &tx);
            writer.abort();
            return Ok(());
        }
        READ_CALLS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let allow_fast_send = config.acl_policy.is_none()
            && config.acl_secrets.is_empty()
            && config.acl_keys.is_empty()
            && config.acl_runtime_path.is_none()
            && acl2_policy().is_none();
        loop {
            let frame = decode_frame(&mut buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            let Some(frame) = frame else { break };
            READ_FRAMES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let serialize_type = frame.serialize_type;
            let cmd = RemotingCommand::decode_for_server(frame, allow_fast_send)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            if cmd.is_response() {
                if let Some(waiter) = pending_client_requests()
                    .lock()
                    .unwrap()
                    .remove(&cmd.opaque)
                {
                    let _ = waiter.send(cmd);
                }
                continue;
            }
            let oneway = cmd.is_oneway();
            let opaque = cmd.opaque;
            if cmd.code == request_code::PULL_MESSAGE {
                // Long-poll pulls can wait up to 1s. Run them off the
                // connection loop so SEND/CONSUMER_SEND_MSG_BACK on the same
                // connection are not blocked behind a parked pull.
                let config = Arc::clone(&config);
                let tx = tx.clone();
                let principal = principal.clone();
                tokio::spawn(async move {
                    match handle_command(cmd, &config, &tx, peer, principal.as_deref()).await {
                        Ok(Some(mut resp)) => {
                            keep_response_encoding(&mut resp, serialize_type);
                            let _ = tx.send(resp);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            let _ = tx.send(command_error_response(err, opaque));
                        }
                    }
                });
                continue;
            }
            let resp = match handle_command(cmd, &config, &tx, peer, principal.as_deref()).await {
                Ok(resp) => resp,
                Err(err) => Some(command_error_response(err, opaque)),
            };
            if !oneway {
                if let Some(mut resp) = resp {
                    keep_response_encoding(&mut resp, serialize_type);
                    tx.send(resp).map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::BrokenPipe, "writer closed")
                    })?;
                }
            }
        }
    }
}

/// Preserve an explicitly binary response (serialize_type == 1). Older
/// JSON-constructed responses still mirror the request encoding as before.
fn keep_response_encoding(resp: &mut RemotingCommand, request_serialize_type: u8) {
    if resp.serialize_type == 0 {
        resp.serialize_type = request_serialize_type;
    }
}

/// Add the `CLUSTER` property to request-reply messages, matching 4.9.8.
fn add_reply_cluster_property(msg: &mut mq_protocol::message::StoredMessage, cluster: &str) {
    let mut has_reply = false;
    let mut has_cluster = false;
    for kv in msg
        .properties
        .split(mq_protocol::message::PROPERTY_SEPARATOR)
    {
        let mut it = kv.splitn(2, mq_protocol::message::NAME_VALUE_SEPARATOR);
        let Some(key) = it.next() else {
            continue;
        };
        if it.next().is_none() {
            continue;
        }
        match key {
            "REPLY_TO_CLIENT" => has_reply = true,
            "CLUSTER" => has_cluster = true,
            _ => {}
        }
    }
    if !has_reply || has_cluster {
        return;
    }
    if !msg.properties.is_empty() {
        msg.properties
            .push(mq_protocol::message::PROPERTY_SEPARATOR);
    }
    msg.properties.push_str("CLUSTER");
    msg.properties
        .push(mq_protocol::message::NAME_VALUE_SEPARATOR);
    msg.properties.push_str(cluster);
}

fn socket_buffer(name: &str) -> Option<u32> {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|bytes| *bytes >= 4096)
}

static READ_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static READ_FRAMES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (socket reads, frames decoded) — the ratio tells whether clients pipeline
/// several requests per read, which decides if connection-level batching can
/// ever pay off.
pub fn read_batch_stats() -> (u64, u64) {
    (
        READ_CALLS.load(std::sync::atomic::Ordering::Relaxed),
        READ_FRAMES.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Build a pull response with the four queue-offset ext fields RocketMQ
/// clients read (`suggestWhichBrokerId`/`nextBeginOffset`/`minOffset`/`maxOffset`).
fn pull_response(
    code: i32,
    opaque: i32,
    next_begin: i64,
    min_offset: i64,
    max_offset: i64,
    suggest_which_broker_id: i64,
) -> RemotingCommand {
    let mut resp = RemotingCommand::response(code, opaque);
    PullMessageResponse {
        suggest_which_broker_id,
        next_begin_offset: next_begin,
        min_offset,
        max_offset,
    }
    .apply(&mut resp);
    resp
}

/// Send CONTROLLER_REGISTER_BROKER(1003) to a Remoting controller.
/// 向 Remoting controller 发送 1003 注册。
fn register_with_remoting_controller(addr: &str, cluster: &str, broker_name: &str) -> bool {
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
    let mut request = RemotingCommand::request(request_code::CONTROLLER_REGISTER_BROKER, 1);
    request.put_ext("cluster", cluster);
    request.put_ext("brokerName", broker_name);
    let Ok(bytes) = request.encode() else {
        return false;
    };
    if stream.write_all(&bytes).is_err() {
        return false;
    }
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let Ok(read) = stream.read(&mut chunk) else {
            return false;
        };
        if read == 0 {
            return false;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buffer) {
            if let Ok(response) = RemotingCommand::decode(frame) {
                return response.code == response_code::SUCCESS;
            }
        }
    }
}

/// Persist runtime ACL accounts to the configured sidecar file.
/// 将运行期 ACL 账户写入配置文件。
fn persist_acl_runtime(config: &BrokerConfig) {
    let (Some(path), Some(policy)) = (&config.acl_runtime_path, &config.acl_policy) else {
        return;
    };
    let accounts = policy.read().unwrap().runtime_snapshot();
    if let Ok(bytes) = serde_json::to_vec(&accounts) {
        let _ = std::fs::write(path, bytes);
    }
}

/// Active timer engine: F (file timing wheel, the implemented one) or R (RocksDB,
/// not available in this build).
/// 当前定时引擎：F（已实现的文件时间轮）或 R（本构建不可用的 RocksDB）。
fn timer_engine() -> &'static std::sync::Mutex<String> {
    static ENGINE: std::sync::OnceLock<std::sync::Mutex<String>> = std::sync::OnceLock::new();
    ENGINE.get_or_init(|| {
        let engine = std::env::var("MQ_TIMER_ENGINE")
            .ok()
            .filter(|value| value == "R" || value == "F")
            .unwrap_or_else(|| "F".to_string());
        std::sync::Mutex::new(engine)
    })
}

/// SWITCH_TIMER_ENGINE (5001): accept `E_T=F`; reject `E_T=R` because this build
/// has no RocksDB timeline store.
/// SWITCH_TIMER_ENGINE（5001）：接受 `E_T=F`；因无 RocksDB timeline store 拒绝 `E_T=R`。
fn handle_switch_timer_engine(
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> RemotingCommand {
    let engine = pop_ext(ext, "E_T");
    match engine.as_str() {
        "F" => {
            *timer_engine().lock().expect("timer engine lock") = "F".to_string();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.remark = Some("switch timer engine success".to_string());
            resp
        }
        "R" if cfg!(feature = "rocksdb")
            && matches!(
                std::env::var("MQ_TIMER_ROCKSDB_ENABLE").as_deref(),
                Ok("1") | Ok("true")
            ) =>
        {
            *timer_engine().lock().expect("timer engine lock") = "R".to_string();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.remark = Some("switch timer engine success".to_string());
            resp
        }
        "R" => RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
            .with_remark("timerRocksDBEnable must be configured true when broker start"),
        _ => RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
            .with_remark("param error"),
    }
}

/// Last timestamp processed by the delayed-message loop.
/// 延迟消息循环最近处理的时间戳。
static TIMER_CHECKPOINT_MS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
/// Number of delayed messages delivered since start.
/// 启动以来投递的延迟消息数。
static TIMER_DELIVERED_TOTAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Record one delayed-delivery pass (called by the broker delayed loop).
/// 记录一次延迟投递循环（由 broker 延迟循环调用）。
pub fn record_timer_checkpoint(checkpoint_ms: i64, delivered: u64) {
    TIMER_CHECKPOINT_MS.store(checkpoint_ms, std::sync::atomic::Ordering::Relaxed);
    if delivered > 0 {
        TIMER_DELIVERED_TOTAL.fetch_add(delivered, std::sync::atomic::Ordering::Relaxed);
    }
}

/// GET_TIMER_CHECK_POINT (60): 56-byte TimerCheckpoint layout
/// (lastReadTimeMs, lastTimerLogFlushPos, lastTimerQueueOffset, masterTimerQueueOffset).
/// GET_TIMER_CHECK_POINT（60）：56 字节 TimerCheckpoint 布局。
fn handle_timer_checkpoint(opaque: i32) -> RemotingCommand {
    // 5.5.1 TimerCheckpoint.encode allocates 56 bytes (4 longs + version tail).
    // 5.5.1 TimerCheckpoint.encode 固定 56 字节（4 个 long + 版本尾部）。
    let mut body = vec![0u8; 56];
    body[0..8].copy_from_slice(
        &TIMER_CHECKPOINT_MS
            .load(std::sync::atomic::Ordering::Relaxed)
            .to_be_bytes(),
    );
    body[8..16].copy_from_slice(&0i64.to_be_bytes());
    body[16..24].copy_from_slice(&0i64.to_be_bytes());
    body[24..32].copy_from_slice(&0i64.to_be_bytes());
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = bytes::Bytes::from(body);
    resp
}

/// GET_TIMER_METRICS (61): JSON timing counters.
/// GET_TIMER_METRICS（61）：JSON 计数。
fn handle_timer_metrics(opaque: i32) -> RemotingCommand {
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = serde_json::to_vec(&serde_json::json!({
        "timerDeliverTotal": TIMER_DELIVERED_TOTAL.load(std::sync::atomic::Ordering::Relaxed),
        "lastReadTimeMs": TIMER_CHECKPOINT_MS.load(std::sync::atomic::Ordering::Relaxed),
        "engine": timer_engine().lock().expect("timer engine lock").clone(),
    }))
    .unwrap_or_default()
    .into();
    resp
}

/// Process-wide lite event bus (subscription changes wake POP_LITE waiters).
/// 进程级 lite 事件总线（订阅变更唤醒 POP_LITE 等待者）。
fn lite_events() -> &'static mq_lite::LiteEventBus {
    static BUS: std::sync::OnceLock<mq_lite::LiteEventBus> = std::sync::OnceLock::new();
    BUS.get_or_init(mq_lite::LiteEventBus::new)
}

/// LITE_SUBSCRIPTION_CTL (200071): apply PARTIAL/COMPLETE ADD/REMOVE for a group.
/// LITE_SUBSCRIPTION_CTL（200071）：对消费组应用 PARTIAL/COMPLETE ADD/REMOVE。
fn handle_lite_subscription_ctl(
    config: &BrokerConfig,
    body: &[u8],
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let request: serde_json::Value = serde_json::from_slice(body)
        .map_err(|err| MqError::Protocol(format!("invalid lite ctl body: {err}")))?;
    let Some(subscriptions) = request
        .get("subscriptionSet")
        .and_then(|value| value.as_array())
    else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("subscriptionSet is required"),
        );
    };
    for item in subscriptions {
        let group = item
            .get("group")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        if group.is_empty() {
            return Ok(
                RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                    .with_remark("group is required"),
            );
        }
        let action = item
            .get("action")
            .and_then(|value| value.as_str())
            .unwrap_or("PARTIAL_ADD")
            .to_ascii_uppercase();
        let topics: Vec<&str> = item
            .get("liteTopicSet")
            .and_then(|value| value.as_array())
            .map(|set| set.iter().filter_map(|v| v.as_str()).collect())
            .unwrap_or_default();
        if matches!(action.as_str(), "PARTIAL_ADD" | "COMPLETE_ADD")
            && !config.store.group_consume_enabled(group)
        {
            return Ok(RemotingCommand::response(
                response_code::ILLEGAL_OPERATION,
                opaque,
            )
            .with_remark("Consumer group is not allowed to consume."));
        }
        if action == "PARTIAL_ADD" {
            let max_subscriptions = std::env::var("MQ_LITE_MAX_SUBSCRIPTIONS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|limit| *limit > 0)
                .unwrap_or(100_000);
            if config.store.lite_subscription_count() >= max_subscriptions {
                return Ok(RemotingCommand::response(
                    response_code::LITE_SUBSCRIPTION_QUOTA_EXCEEDED,
                    opaque,
                )
                .with_remark(format!(
                    "lite subscription quota exceeded {max_subscriptions}"
                )));
            }
        }
        if !matches!(
            action.as_str(),
            "PARTIAL_ADD" | "PARTIAL_REMOVE" | "COMPLETE_ADD" | "COMPLETE_REMOVE"
        ) {
            return Ok(
                RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                    .with_remark(format!("unknown lite action: {action}")),
            );
        }
        let bind_topic = item
            .get("topic")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        let client_id = item
            .get("clientId")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        if !bind_topic.is_empty() {
            let owned_topics: Vec<String> =
                topics.iter().map(|topic| topic.to_string()).collect();
            config.store.sync_lite_subscription_for_client(
                client_id,
                group,
                bind_topic,
                action.as_str(),
                &owned_topics,
            );
            if action == "PARTIAL_ADD" {
                if let Some(option) = item.get("offsetOption") {
                    apply_lite_offset_option(config, group, bind_topic, &owned_topics, option);
                }
            }
        }
        lite_events().publish(mq_lite::LiteEvent {
            group: group.to_string(),
            topic: item
                .get("topic")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string(),
            action,
            lite_topics: topics.iter().map(|topic| topic.to_string()).collect(),
        });
        config.delivery_notify.notify_waiters();
        if !client_id.is_empty() {
            lite_clients().lock().expect("lite client lock").insert(
                client_id.to_string(),
                serde_json::json!({
                    "clientId": client_id,
                    "group": group,
                    "topic": item.get("topic").and_then(|value| value.as_str()).unwrap_or_default(),
                    "liteTopicSet": config.store.lite_group_topics(group),
                }),
            );
        }
    }
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

/// Apply the Remoting LiteSubscriptionDTO offsetOption with 5.5.1
/// `LiteSubscriptionRegistryImpl.resetOffset` semantics.
fn apply_lite_offset_option(
    config: &BrokerConfig,
    group: &str,
    bind_topic: &str,
    lite_topics: &[String],
    option: &serde_json::Value,
) {
    let kind = option
        .get("type")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_ascii_uppercase();
    let value = option
        .get("value")
        .and_then(|value| value.as_i64())
        .unwrap_or_default();
    for lite in lite_topics {
        let lmq = mq_lite::encode_lite_lmq_topic(bind_topic, lite);
        let current = config.store.query_offset(group, &lmq, 0);
        let target = match kind.as_str() {
            "POLICY" => match value {
                1 => Some(0),
                2 => Some(config.store.max_offset(&lmq, 0)),
                _ => None,
            },
            "OFFSET" => Some(value.max(0)),
            "TAIL_N" => Some((current - value).max(0)),
            // TIMESTAMP is silently ignored by 5.5.1 as well.
            _ => None,
        };
        if let Some(target) = target {
            if target != current {
                config.store.update_offset(group, &lmq, 0, target);
                pop_leases().clear_topic(group, &lmq);
            }
        }
    }
}

/// Client id -> last applied subscription snapshot (for GET_LITE_CLIENT_INFO).
/// clientId -> 最近一次订阅快照（供 GET_LITE_CLIENT_INFO 使用）。
fn lite_clients() -> &'static std::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>
{
    static CLIENTS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>,
    > = std::sync::OnceLock::new();
    CLIENTS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// GET_BROKER_LITE_INFO (200074): all lite groups and their subscriptions.
/// GET_BROKER_LITE_INFO（200074）：全部 lite 组及其订阅。
fn handle_get_broker_lite_info(config: &BrokerConfig, opaque: i32) -> RemotingCommand {
    let groups: Vec<serde_json::Value> = config
        .store
        .all_lite_subscriptions()
        .into_iter()
        .map(|(group, topics)| serde_json::json!({"group": group, "liteTopicSet": topics}))
        .collect();
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = serde_json::to_vec(&serde_json::json!({"groups": groups}))
        .unwrap_or_default()
        .into();
    resp
}

/// GET_LITE_TOPIC_INFO (200076): groups subscribed to one lite topic.
/// GET_LITE_TOPIC_INFO（200076）：订阅某个 lite topic 的组。
fn handle_get_lite_topic_info(config: &BrokerConfig, body: &[u8], opaque: i32) -> RemotingCommand {
    let request: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let topic = request
        .get("topic")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let groups = config.store.lite_topic_groups(topic);
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = serde_json::to_vec(&serde_json::json!({
        "topic": topic,
        "groups": groups,
    }))
    .unwrap_or_default()
    .into();
    resp
}

/// GET_LITE_CLIENT_INFO (200077): JSON snapshot for one client id.
/// GET_LITE_CLIENT_INFO（200077）：返回单个客户端 id 的订阅快照。
fn handle_get_lite_client_info(body: &[u8], opaque: i32) -> RemotingCommand {
    let request: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let client_id = request
        .get("clientId")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let snapshot = lite_clients()
        .lock()
        .expect("lite client lock")
        .get(client_id)
        .cloned()
        .unwrap_or_else(|| serde_json::json!({"clientId": client_id, "liteTopicSet": []}));
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = serde_json::to_vec(&snapshot).unwrap_or_default().into();
    resp
}

/// GET_LITE_GROUP_INFO (200078): JSON `{group, liteTopicSet}` for one group.
/// GET_LITE_GROUP_INFO（200078）：返回单组的 `{group, liteTopicSet}`。
fn handle_get_lite_group_info(config: &BrokerConfig, body: &[u8], opaque: i32) -> RemotingCommand {
    let request: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let group = request
        .get("group")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let payload = serde_json::json!({
        "group": group,
        "liteTopicSet": config.store.lite_group_topics(group),
    });
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = serde_json::to_vec(&payload).unwrap_or_default().into();
    resp
}

/// In-memory PULL/POP mode per (topic, group). 5.5.1 persists this in the broker
/// config; the baseline keeps it in memory and exposes GET_ALL for inspection.
/// 每个 (topic, group) 的 PULL/POP 模式（内存）；5.5.1 持久化到 broker 配置，
/// 当前基线为内存并通过 GET_ALL 暴露。
fn message_request_modes(
) -> &'static std::sync::Mutex<std::collections::HashMap<(String, String), serde_json::Value>> {
    static MODES: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(String, String), serde_json::Value>>,
    > = std::sync::OnceLock::new();
    MODES.get_or_init(|| {
        let mut modes = std::collections::HashMap::new();
        if let Ok(kv) = broker_kv().lock() {
            for ((namespace, _key), value) in kv.iter() {
                if namespace != "consumeMode" {
                    continue;
                }
                let Ok(entry) = serde_json::from_str::<serde_json::Value>(value) else {
                    continue;
                };
                let topic = entry.get("topic").and_then(|v| v.as_str());
                let group = entry.get("consumerGroup").and_then(|v| v.as_str());
                if let (Some(topic), Some(group)) = (topic, group) {
                    modes.insert((topic.to_string(), group.to_string()), entry);
                }
            }
        }
        std::sync::Mutex::new(modes)
    })
}

/// 5.5.1 AllocateMessageQueueAveragely / ByCircle share for one consumer.
fn allocate_queue_share(
    queue_ids: &[i64],
    cid_count: usize,
    index: usize,
    strategy: &str,
) -> Vec<i64> {
    if cid_count == 0 || index >= cid_count {
        return Vec::new();
    }
    let total = queue_ids.len();
    if strategy == "AVG_BY_CIRCLE" {
        queue_ids
            .iter()
            .enumerate()
            .filter(|(slot, _)| slot % cid_count == index)
            .map(|(_, queue_id)| *queue_id)
            .collect()
    } else if strategy.is_empty() || strategy == "AVG" {
        let remainder = total % cid_count;
        let average = if total <= cid_count {
            1
        } else if remainder > 0 && index < remainder {
            total / cid_count + 1
        } else {
            total / cid_count
        };
        let start = if remainder > 0 && index < remainder {
            index * average
        } else {
            index * average + remainder
        }
        .min(total);
        let range = average.min(total.saturating_sub(start));
        queue_ids[start..start + range].to_vec()
    } else {
        Vec::new()
    }
}

fn handle_set_message_request_mode(
    config: &BrokerConfig,
    body: &[u8],
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let request: serde_json::Value = serde_json::from_slice(body)
        .map_err(|err| MqError::Protocol(format!("invalid set-mode body: {err}")))?;
    let topic = request
        .get("topic")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string();
    let group = request
        .get("consumerGroup")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string();
    if topic.is_empty() || group.is_empty() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("topic and consumerGroup are required"),
        );
    }
    if topic.starts_with("%RETRY%") {
        return Ok(
            RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                .with_remark("retry topic is not allowed to set mode"),
        );
    }
    if !config.store.topic_exists(&topic) {
        return Ok(
            RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque)
                .with_remark(format!("topic[{topic}] not exist")),
        );
    }
    if !config
        .store
        .subscription_groups()
        .iter()
        .any(|existing| existing == &group)
    {
        return Ok(
            RemotingCommand::response(response_code::SUBSCRIPTION_GROUP_NOT_EXIST, opaque)
                .with_remark("subscription group does not exist"),
        );
    }
    let mode = request
        .get("mode")
        .and_then(|value| value.as_str())
        .unwrap_or("PULL")
        .to_ascii_uppercase();
    if mode != "PULL" && mode != "POP" {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("mode must be PULL or POP"),
        );
    }
    let stored = serde_json::json!({
        "topic": topic,
        "consumerGroup": group,
        "mode": mode,
        "popShareQueueNum": request.get("popShareQueueNum").and_then(|v| v.as_i64()).unwrap_or(0),
    });
    let key = format!("{topic}\u{1}{group}");
    message_request_modes()
        .lock()
        .expect("request mode lock")
        .insert((topic, group), stored.clone());
    if let Ok(mut kv) = broker_kv().lock() {
        kv.insert(("consumeMode".to_string(), key), stored.to_string());
    }
    save_broker_kv(config.store.root());
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

fn handle_get_message_request_mode(opaque: i32) -> RemotingCommand {
    let modes = message_request_modes()
        .lock()
        .expect("request mode lock")
        .values()
        .cloned()
        .collect::<Vec<_>>();
    let body = serde_json::to_vec(&modes).unwrap_or_default();
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.body = bytes::Bytes::from(body);
    resp
}

/// Per-process POP lease table (5.x invisible-time semantics).
/// 进程级 POP 租约表（5.x 不可见时间语义）。
fn pop_leases() -> &'static crate::pop::PopLeaseManager {
    static LEASES: std::sync::OnceLock<crate::pop::PopLeaseManager> = std::sync::OnceLock::new();
    LEASES.get_or_init(crate::pop::PopLeaseManager::new)
}

fn pop_ext(ext: Option<&std::collections::BTreeMap<String, String>>, key: &str) -> String {
    ext.and_then(|fields| fields.get(key))
        .cloned()
        .unwrap_or_default()
}

fn pop_ext_i64(
    ext: Option<&std::collections::BTreeMap<String, String>>,
    key: &str,
    default: i64,
) -> i64 {
    pop_ext(ext, key).parse().unwrap_or(default)
}

/// Remoting POP_MESSAGE: pull a batch under invisible leases and return the
/// RocketMQ message body with each message carrying a `POP_CK` extra-info
/// property for ACK/ChangeInvisible.
/// Remoting POP_MESSAGE：在不可见租约下取一批消息，返回 RocketMQ 消息体，并为每条
/// 消息写入 `POP_CK` extraInfo 属性，供 ACK/ChangeInvisible 使用。
/// POP redelivery limit before a message is moved to `%DLQ%<group>`.
/// POP 重投上限，超过后移入 `%DLQ%<group>`。
fn max_pop_attempts() -> u32 {
    static LIMIT: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("MQ_POP_MAX_ATTEMPTS")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|limit| *limit > 0)
            .unwrap_or(16)
    })
}

/// Expired leases are either left visible again (retry) or, once the attempt
/// limit is reached, copied to the group's DLQ topic and the offset advanced.
/// 过期租约默认重新可见（重试）；达到重投上限后复制到该组的 DLQ topic 并推进位点。
pub fn revive_pop_leases(store: &BrokerStore, now: std::time::Instant) {
    let limit = max_pop_attempts();
    for key in pop_leases().revive_expired(now) {
        let attempts = pop_leases().attempts(&key);
        if attempts < limit {
            continue;
        }
        let Ok((messages, _, _)) = store.read(&key.topic, key.queue_id, key.offset, 1) else {
            continue;
        };
        let Some(mut message) = messages.into_iter().next() else {
            continue;
        };
        message.topic = format!("%DLQ%{}", key.group);
        message.msg_id = mq_protocol::message::new_msg_id();
        message.reconsume_times = attempts as i32;
        message.queue_offset = 0;
        message.physical_offset = 0;
        if store.append(message).is_err() {
            continue;
        }
        pop_leases().clear_attempts(&key);
        let target = key.offset.saturating_add(1);
        if target > store.query_offset(&key.group, &key.topic, key.queue_id) {
            store.update_offset(&key.group, &key.topic, key.queue_id, target);
        }
    }
}

async fn handle_pop_message(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let topic = pop_ext(ext, "topic");
    if !group.is_empty() && !config.store.group_consume_enabled(&group) {
        return Ok(
            RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                .with_remark(format!("subscription group no permission, {group}")),
        );
    }
    if !config.store.topic_exists(&topic) {
        return Ok(
            RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque)
                .with_remark(format!("topic[{topic}] not exist, apply first please!")),
        );
    }
    let requested_queue_id = pop_ext_i64(ext, "queueId", 0) as i32;
    // Static topic: a logical queue maps to local physical queues via
    // TopicQueueMappingDetail.hostedQueues; fall back to the requested queue.
    let physical_queues: Vec<i32> = {
        let mut ids = Vec::new();
        if let Some(mapping) = config.store.static_mapping(&topic) {
            if let Some(items) = mapping
                .get("hostedQueues")
                .and_then(|queues| queues.get(requested_queue_id.to_string()))
                .and_then(|items| items.as_array())
            {
                for item in items {
                    let local = item["brokerName"]
                        .as_str()
                        .map(|broker| broker == config.broker_name)
                        .unwrap_or(true);
                    if local {
                        if let Some(physical) = item["physicalQueueId"].as_i64() {
                            ids.push(physical as i32);
                        }
                    }
                }
            }
        }
        if ids.is_empty() {
            ids.push(requested_queue_id);
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    };
    let max = pop_ext_i64(ext, "maxMsgNums", 32).clamp(1, 1024) as usize;
    let invisible = pop_ext_i64(ext, "invisibleTime", 60_000).max(1);
    let poll = pop_ext_i64(ext, "pollTime", 0);
    let attempt = pop_ext(ext, "attemptId");
    let ordered = pop_ext(ext, "order").eq_ignore_ascii_case("true");
    let pop_time = mq_common::now_ms();
    let mut body = Vec::new();
    let mut delivered = 0usize;
    let mut max_offset = 0i64;
    let mut start_offset = 0i64;
    // Two passes at most: one immediate read plus one long-poll wait, matching
    // the POP suspend behaviour used by 5.x clients.
    // 最多两轮：立即读取 + 一次长轮询等待，对齐 5.x 客户端的 POP suspend 行为。
    for pass in 0..2 {
        let now = std::time::Instant::now();
        revive_pop_leases(&config.store, now);
        for &queue_id in &physical_queues {
            if delivered >= max {
                break;
            }
            start_offset = config.store.query_offset(&group, &topic, queue_id);
            let (raw, _, current_max) =
                config
                    .store
                    .read(&topic, queue_id, start_offset, (max * 2).min(64))?;
            max_offset = current_max;
            for mut message in raw {
                if delivered >= max {
                    break;
                }
                let key = crate::pop::LeaseKey::new(&group, &topic, queue_id, message.queue_offset);
                if pop_leases().is_invisible(&key, now) {
                    if ordered {
                        // Ordered POP never skips over an in-flight message.
                        // 顺序 POP 不允许越过仍在途的消息。
                        break;
                    }
                    continue;
                }
                pop_leases().reserve(
                    key.clone(),
                    std::time::Duration::from_millis(invisible as u64),
                    &attempt,
                    now,
                );
                let retry = pop_leases().attempts(&key).saturating_sub(1);
                let extra = crate::pop::PopExtraInfo {
                    ck_offset: start_offset,
                    pop_time,
                    invisible_time: invisible,
                    revive_qid: 0,
                    retry: retry.to_string(),
                    broker_name: config.broker_name.clone(),
                    queue_id,
                    msg_offset: message.queue_offset,
                };
                let mut properties = message.properties.clone();
                if !properties.ends_with(mq_protocol::message::PROPERTY_SEPARATOR) {
                    properties.push(mq_protocol::message::PROPERTY_SEPARATOR);
                }
                properties.push_str("POP_CK\u{1}");
                properties.push_str(&crate::pop::build_extra_info(&extra));
                properties.push(mq_protocol::message::PROPERTY_SEPARATOR);
                message.properties = properties;
                body.extend_from_slice(&message.encode());
                delivered += 1;
            }
        }
        if delivered > 0 || poll <= 0 || pass == 1 {
            break;
        }
        let wait = poll_wait_ms(poll, long_poll_max_ms());
        let _ = timeout(
            Duration::from_millis(wait),
            config.delivery_notify.notified(),
        )
        .await;
    }
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.put_ext("popTime", pop_time.to_string());
    resp.put_ext("invisibleTime", invisible.to_string());
    resp.put_ext("reviveQid", "0");
    resp.put_ext(
        "restNum",
        (max_offset - start_offset - delivered as i64)
            .max(0)
            .to_string(),
    );
    resp.put_ext("startOffsetInfo", String::new());
    resp.put_ext("msgOffsetInfo", String::new());
    resp.body = bytes::Bytes::from(body);
    Ok(resp)
}

/// NOTIFICATION (200054): POP long-poll clients ask whether a queue/topic has
/// unconsumed messages; answer hasMsg/pollingFull.
fn handle_notification(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let topic = pop_ext(ext, "topic");
    if !config.store.topic_exists(&topic) {
        return Ok(
            RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque)
                .with_remark(format!("topic[{topic}] not exist, apply first please!")),
        );
    }
    let requested_queue = pop_ext_i64(ext, "queueId", -1);
    let queues: Vec<i32> = if requested_queue >= 0 {
        vec![requested_queue as i32]
    } else {
        (0..config.store.topic_queue_nums(&topic).0).collect()
    };
    let has_msg = queues.iter().any(|queue_id| {
        config.store.max_offset(&topic, *queue_id)
            > config.store.query_offset(&group, &topic, *queue_id)
    });
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.put_ext("hasMsg", if has_msg { "true" } else { "false" });
    resp.put_ext("pollingFull", "false");
    Ok(resp)
}

/// POLLING_INFO (200055): report how many POP long polls are waiting on a queue.
/// This broker does not track suspended polls, so the answer is always 0.
fn handle_polling_info(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let topic = pop_ext(ext, "topic");
    if !config.store.topic_exists(&topic) {
        return Ok(
            RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque)
                .with_remark(format!("topic[{topic}] not exist, apply first please!")),
        );
    }
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.put_ext("pollingNum", "0");
    Ok(resp)
}

/// RECALL_MESSAGE (370): cancel a scheduled message identified by a v1 recall
/// handle (`v1 topic brokerName timestamp messageId`, base64 URL).
/// RECALL_MESSAGE（370）：按 v1 撤回句柄取消定时消息。
fn handle_recall_message(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    use base64::Engine;
    let topic = pop_ext(ext, "topic");
    let handle = pop_ext(ext, "recallHandle");
    let decoded = base64::engine::general_purpose::URL_SAFE
        .decode(handle.as_bytes())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(handle.as_bytes()));
    let Ok(decoded) = decoded else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, handle is invalid"),
        );
    };
    let Ok(text) = String::from_utf8(decoded) else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, handle is invalid"),
        );
    };
    let parts: Vec<&str> = text.split(' ').collect();
    if parts.len() < 5 || parts[0] != "v1" {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, handle is invalid"),
        );
    }
    let (handle_topic, timestamp, message_id) = (parts[1], parts[3], parts[4]);
    if handle_topic != topic {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, topic not match"),
        );
    }
    let Ok(deliver_at) = timestamp.parse::<i64>() else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, timestamp invalid"),
        );
    };
    if deliver_at <= mq_common::now_ms() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, message is not pending"),
        );
    }
    if config.store.cancel_delay(message_id).is_none() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("recall failed, message is not pending"),
        );
    }
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

/// ACK_LITE_MESSAGE (200072): acknowledge a lite delivery by mapping the lite
/// topic to its `%LMQ%<name>` queue and releasing the POP lease.
/// ACK_LITE_MESSAGE（200072）：把 lite topic 映射到 `%LMQ%<name>` 队列并释放 POP 租约。
fn handle_ack_lite_message(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let lite_topic = pop_ext(ext, "liteTopic");
    if lite_topic.is_empty() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("liteTopic is required"),
        );
    }
    let Some(extra) = crate::pop::parse_extra_info(&pop_ext(ext, "extraInfo")) else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("invalid POP extraInfo"),
        );
    };
    let bind_topic = pop_ext(ext, "topic");
    if bind_topic.is_empty() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("topic is required"),
        );
    }
    let topic = mq_lite::encode_lite_lmq_topic(&bind_topic, &lite_topic);
    let attempt = pop_ext(ext, "attemptId");
    let key = crate::pop::LeaseKey::new(&group, &topic, extra.queue_id, extra.msg_offset);
    let acked = pop_leases().ack_with_attempt(&key, &attempt, std::time::Instant::now());
    if acked {
        let target = extra.msg_offset.saturating_add(1);
        if target > config.store.query_offset(&group, &topic, extra.queue_id) {
            config
                .store
                .update_offset(&group, &topic, extra.queue_id, target);
        }
    }
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

/// POP_LITE_MESSAGE (200070): fan out over the group's subscribed lite topics and
/// lease messages from their `%LMQ%<name>` queues.
/// POP_LITE_MESSAGE（200070）：按组订阅的 lite topic 逐个从 `%LMQ%<name>` 队列租出消息。
async fn handle_pop_lite_message(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let max = pop_ext_i64(ext, "maxMsgNum", 32).clamp(1, 1024) as usize;
    let invisible = pop_ext_i64(ext, "invisibleTime", 60_000).max(1);
    let attempt = pop_ext(ext, "attemptId");
    let poll = pop_ext_i64(ext, "pollTime", 0);
    let bind_topic = pop_ext(ext, "topic");
    if bind_topic.is_empty() {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("topic is required"),
        );
    }
    let now = std::time::Instant::now();
    let pop_time = mq_common::now_ms();
    revive_pop_leases(&config.store, now);
    let lite_topics = config.store.lite_subscriptions(&group, &bind_topic);
    // Collect candidates from every subscribed lite queue, then merge by store
    // timestamp so one busy lite topic cannot starve the others.
    // 从全部订阅 lite 队列收集候选，再按存储时间合并，避免单个繁忙 lite topic 饿死其他。
    let mut candidates: Vec<mq_protocol::message::StoredMessage> = Vec::new();
    for lite in &lite_topics {
        let topic = mq_lite::encode_lite_lmq_topic(&bind_topic, lite);
        let offset = config.store.query_offset(&group, &topic, 0);
        if let Ok((messages, _, _)) = config.store.read(&topic, 0, offset, max * 2) {
            candidates.extend(messages);
        }
    }
    candidates.sort_by(|left, right| {
        left.store_timestamp
            .cmp(&right.store_timestamp)
            .then_with(|| left.topic.cmp(&right.topic))
            .then_with(|| left.queue_offset.cmp(&right.queue_offset))
    });
    let mut body = Vec::new();
    let mut delivered = 0usize;
    for mut message in candidates {
        if delivered >= max {
            break;
        }
        let key = crate::pop::LeaseKey::new(&group, &message.topic, 0, message.queue_offset);
        if pop_leases().is_invisible(&key, now) {
            continue;
        }
        let offset = config.store.query_offset(&group, &message.topic, 0);
        pop_leases().reserve(
            key.clone(),
            std::time::Duration::from_millis(invisible as u64),
            &attempt,
            now,
        );
        let retry = pop_leases().attempts(&key).saturating_sub(1);
        let extra = crate::pop::PopExtraInfo {
            ck_offset: offset,
            pop_time,
            invisible_time: invisible,
            revive_qid: 0,
            retry: retry.to_string(),
            broker_name: config.broker_name.clone(),
            queue_id: 0,
            msg_offset: message.queue_offset,
        };
        let mut properties = message.properties.clone();
        if !properties.ends_with(mq_protocol::message::PROPERTY_SEPARATOR) {
            properties.push(mq_protocol::message::PROPERTY_SEPARATOR);
        }
        properties.push_str("POP_CK\u{1}");
        properties.push_str(&crate::pop::build_extra_info(&extra));
        properties.push(mq_protocol::message::PROPERTY_SEPARATOR);
        message.properties = properties;
        body.extend_from_slice(&message.encode());
        delivered += 1;
    }
    if delivered == 0 && poll > 0 {
        let wait = poll_wait_ms(poll, long_poll_max_ms());
        let _ = timeout(
            Duration::from_millis(wait),
            config.delivery_notify.notified(),
        )
        .await;
    }
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.put_ext("popTime", pop_time.to_string());
    resp.put_ext("invisibleTime", invisible.to_string());
    resp.put_ext("reviveQid", "0");
    resp.put_ext("restNum", "0");
    resp.put_ext("startOffsetInfo", String::new());
    resp.put_ext("msgOffsetInfo", String::new());
    resp.body = bytes::Bytes::from(body);
    Ok(resp)
}

/// Remoting ACK_MESSAGE: release the lease and advance the consumer offset.
/// Remoting ACK_MESSAGE：释放租约并推进消费位点。
fn handle_pop_ack(
    config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let topic = pop_ext(ext, "topic");
    let Some(extra) = crate::pop::parse_extra_info(&pop_ext(ext, "extraInfo")) else {
        return Ok(
            RemotingCommand::response(response_code::REQUEST_CODE_NOT_SUPPORTED, opaque)
                .with_remark("invalid POP extraInfo"),
        );
    };
    let queue_id = pop_ext_i64(ext, "queueId", extra.queue_id as i64) as i32;
    let attempt = pop_ext(ext, "attemptId");
    let key = crate::pop::LeaseKey::new(&group, &topic, queue_id, extra.msg_offset);
    let acked = pop_leases().ack_with_attempt(&key, &attempt, std::time::Instant::now());
    if acked {
        let target = extra.msg_offset.saturating_add(1);
        if target > config.store.query_offset(&group, &topic, queue_id) {
            config.store.update_offset(&group, &topic, queue_id, target);
        }
    }
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

/// BATCH_ACK_MESSAGE (200151): acknowledge a bitset of POP offsets per
/// {consumerGroup, topic, queueId, startOffset}. Accepts the Java BitSet as
/// {"words":[...]} or a raw word array.
/// BATCH_ACK_MESSAGE（200151）：按 {consumerGroup, topic, queueId, startOffset} 的
/// 位图批量确认 POP 位点；BitSet 接受 {"words":[...]} 或裸字数组。
fn handle_batch_ack(
    config: &BrokerConfig,
    body: &[u8],
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let request: serde_json::Value = serde_json::from_slice(body)
        .map_err(|err| MqError::Protocol(format!("invalid batch ack body: {err}")))?;
    let Some(acks) = request.get("acks").and_then(|value| value.as_array()) else {
        return Ok(
            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                .with_remark("acks is required"),
        );
    };
    let now = std::time::Instant::now();
    for ack in acks {
        let group = ack
            .get("consumerGroup")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        let topic = ack
            .get("topic")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        let queue_id = ack
            .get("queueId")
            .and_then(|value| value.as_i64())
            .unwrap_or(0) as i32;
        let start = ack
            .get("startOffset")
            .and_then(|value| value.as_i64())
            .unwrap_or(0);
        let words = ack
            .get("bitSet")
            .and_then(|bitset| bitset.get("words").or(Some(bitset)))
            .and_then(|words| words.as_array())
            .cloned()
            .unwrap_or_default();
        let mut highest = None;
        for (word_index, word) in words.iter().enumerate() {
            let Some(word) = word.as_u64() else {
                continue;
            };
            if word == 0 {
                continue;
            }
            for bit in 0..64u32 {
                if word & (1u64 << bit) == 0 {
                    continue;
                }
                let offset = start + (word_index as i64) * 64 + bit as i64;
                let key = crate::pop::LeaseKey::new(group, topic, queue_id, offset);
                pop_leases().ack_with_attempt(&key, "", now);
                highest = Some(highest.map_or(offset, |current: i64| current.max(offset)));
            }
        }
        if let Some(highest) = highest {
            let target = highest.saturating_add(1);
            if target > config.store.query_offset(group, topic, queue_id) {
                config.store.update_offset(group, topic, queue_id, target);
            }
        }
    }
    Ok(RemotingCommand::response(response_code::SUCCESS, opaque))
}

/// Remoting CHANGE_MESSAGE_INVISIBLE_TIME: extend an existing lease.
/// Remoting CHANGE_MESSAGE_INVISIBLE_TIME：延长既有租约的不可见时间。
fn handle_pop_change_invisible(
    _config: &BrokerConfig,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    opaque: i32,
) -> Result<RemotingCommand, MqError> {
    let group = pop_ext(ext, "consumerGroup");
    let topic = pop_ext(ext, "topic");
    let Some(extra) = crate::pop::parse_extra_info(&pop_ext(ext, "extraInfo")) else {
        return Ok(
            RemotingCommand::response(response_code::REQUEST_CODE_NOT_SUPPORTED, opaque)
                .with_remark("invalid POP extraInfo"),
        );
    };
    let invisible = pop_ext_i64(ext, "invisibleTime", extra.invisible_time).max(1);
    let key = crate::pop::LeaseKey::new(&group, &topic, extra.queue_id, extra.msg_offset);
    let now = std::time::Instant::now();
    pop_leases().change_invisible(
        &key,
        std::time::Duration::from_millis(invisible as u64),
        now,
    );
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    resp.put_ext("popTime", extra.pop_time.to_string());
    resp.put_ext("invisibleTime", invisible.to_string());
    resp.put_ext("reviveQid", extra.revive_qid.to_string());
    Ok(resp)
}

/// RocketMQ re-delivers `%RETRY%` messages with `delayLevel = 3 +
/// reconsumeTimes`; `MQ_RETRY_DELAY_MS` overrides the table for tests and
/// operational tuning.
fn retry_delay_ms(next_retry: i32) -> i64 {
    static OVERRIDE: std::sync::OnceLock<Option<i64>> = std::sync::OnceLock::new();
    if let Some(ms) = *OVERRIDE.get_or_init(|| {
        std::env::var("MQ_RETRY_DELAY_MS")
            .ok()
            .and_then(|value| value.parse().ok())
    }) {
        return ms.max(0);
    }
    delay_level_ms(3 + next_retry.clamp(0, 15)).unwrap_or(0)
}

/// RocketMQ answers `FLUSH_DISK_TIMEOUT(10)` when a SYNC-flush append waited
/// longer than `syncFlushTimeout`; the message may still end up stored.
fn flush_timeout_exceeded(sync: bool, elapsed_ms: u64, timeout_ms: u64) -> bool {
    sync && timeout_ms > 0 && elapsed_ms > timeout_ms
}

/// 4.9.8 `topicConfigTable` shape shared by GET_ALL_TOPIC_CONFIG and
/// GET_TOPIC_CONFIG_LIST.
fn topic_config_table(
    config: &BrokerConfig,
    topics: Option<&[String]>,
) -> serde_json::Map<String, serde_json::Value> {
    let names: Vec<String> = match topics {
        Some(list) if !list.is_empty() => list.to_vec(),
        _ => config.store.topic_names(),
    };
    let mut table = serde_json::Map::new();
    for topic in names {
        let (read_queue_nums, write_queue_nums) = config.store.topic_queue_nums(&topic);
        table.insert(
            topic.clone(),
            serde_json::json!({
                "topicName": topic,
                "readQueueNums": read_queue_nums,
                "writeQueueNums": write_queue_nums,
                "perm": config.store.topic_perm(&topic),
                "topicSysFlag": 0,
                "topicFilterType": "SINGLE_TAG",
                "order": false,
                "attributes": format!(
                    "+message.type={}",
                    config.store.topic_message_type(&topic)
                ),
            }),
        );
    }
    table
}

/// Parse `+message.type=FIFO` / `-message.type` admin attribute syntax.
fn parse_topic_message_type_attribute(attributes: &str) -> Option<String> {
    let mut result = None;
    for part in attributes.split(',') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix("+message.type=") {
            let value = value.trim().to_ascii_uppercase();
            if matches!(
                value.as_str(),
                "NORMAL" | "FIFO" | "DELAY" | "TRANSACTION" | "LITE" | "PRIORITY" | "MIXED"
            ) {
                result = Some(value);
            }
        } else if part == "-message.type" {
            result = Some(String::new());
        }
    }
    result
}

/// 5.5.1 TopicMessageType.parseFromMessageProperty for remoting messages.
fn remoting_message_flags(properties: &str) -> (&'static str, bool) {
    let mut trans_msg: Option<&str> = None;
    let mut has_delay = false;
    let mut has_sharding = false;
    let mut has_priority = false;
    let mut has_lite = false;
    let mut has_transfer = false;
    for kv in properties.split(mq_protocol::message::PROPERTY_SEPARATOR) {
        let mut it = kv.splitn(2, mq_protocol::message::NAME_VALUE_SEPARATOR);
        let Some(key) = it.next() else {
            continue;
        };
        let Some(value) = it.next() else {
            continue;
        };
        match key {
            "TRAN_MSG" if trans_msg.is_none() => trans_msg = Some(value),
            "DELAY_LEVEL" | "TIMER_DELIVER_MS" | "TIMER_DELAY_MS" | "TIMER_DELAY_SEC"
            | "DELAY" => has_delay = true,
            "__SHARDINGKEY" => has_sharding = true,
            "_SYS_MSG_PRIORITY_" => has_priority = true,
            "__LITE_TOPIC" => has_lite = true,
            "TRANSFER_FLAG" => has_transfer = true,
            _ => {}
        }
    }
    let message_type = if trans_msg.is_some_and(|value| value.eq_ignore_ascii_case("true")) {
        "TRANSACTION"
    } else if has_delay {
        "DELAY"
    } else if has_sharding {
        "FIFO"
    } else if has_priority {
        "PRIORITY"
    } else if has_lite {
        "LITE"
    } else {
        "NORMAL"
    };
    (message_type, has_transfer)
}

/// Build the 5.5.1 LiteTopic LMQ multi-dispatch shadow for a Remoting message.
fn build_lite_shadow(msg: &StoredMessage) -> Option<StoredMessage> {
    let lite = mq_protocol::message::property_value_ref(&msg.properties, "__LITE_TOPIC")?;
    if lite.is_empty() {
        return None;
    }
    let bind_topic = msg.topic.clone();
    let mut shadow = msg.clone();
    shadow.topic = mq_lite::encode_lite_lmq_topic(&bind_topic, lite);
    shadow.queue_id = 0;
    shadow.queue_offset = 0;
    shadow.physical_offset = 0;
    if !shadow
        .properties
        .ends_with(mq_protocol::message::PROPERTY_SEPARATOR)
    {
        shadow
            .properties
            .push(mq_protocol::message::PROPERTY_SEPARATOR);
    }
    shadow
        .properties
        .push_str(&format!("__LMQ_BIND_TOPIC\u{1}{bind_topic}\u{2}"));
    Some(shadow)
}

fn topic_message_type_conflict(config: &BrokerConfig, msg: &StoredMessage) -> bool {
    if msg.topic.starts_with("%RETRY%")
        || msg.topic.starts_with("%DLQ%")
    {
        return false;
    }
    let (message_type, has_transfer) = remoting_message_flags(&msg.properties);
    if has_transfer {
        return false;
    }
    !config
        .store
        .topic_accepts_message_type(&msg.topic, message_type)
}

/// Reads a command field from the ext map first, then from a JSON body.
fn request_field(
    ext: Option<&std::collections::BTreeMap<String, String>>,
    body: &[u8],
    key: &str,
) -> String {
    if let Some(value) = ext.and_then(|map| map.get(key)) {
        return value.clone();
    }
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|json| {
            json.get(key).map(|value| match value {
                serde_json::Value::String(text) => text.clone(),
                other => other.to_string(),
            })
        })
        .unwrap_or_default()
}

/// Forward a client-invoking request to a consumer connection and relay the
/// answer (used by 307 and 309).
async fn forward_to_consumer(
    config: &BrokerConfig,
    group: &str,
    client_id: &str,
    code: i32,
    opaque: i32,
    cmd: &RemotingCommand,
) -> MqResult<Option<RemotingCommand>> {
    let forward_opaque = CLIENT_REQUEST_OPAQUE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (tx, rx) = tokio::sync::oneshot::channel();
    pending_client_requests()
        .lock()
        .unwrap()
        .insert(forward_opaque, tx);
    let mut forward = RemotingCommand::request(code, forward_opaque);
    forward.ext_fields = cmd.ext_fields.clone();
    forward.body = cmd.body.clone();
    let delivered = if client_id.is_empty() {
        config.consumers.send(group, forward.clone())
    } else {
        config.consumers.send_to(group, client_id, forward.clone())
            || config.consumers.send(group, forward.clone())
    };
    if !delivered {
        pending_client_requests()
            .lock()
            .unwrap()
            .remove(&forward_opaque);
        return Ok(Some(
            RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                .with_remark(format!("the consumer group[{group}] not online")),
        ));
    }
    match tokio::time::timeout(std::time::Duration::from_secs(5), rx).await {
        Ok(Ok(mut response)) => {
            response.opaque = opaque;
            Ok(Some(response))
        }
        _ => {
            pending_client_requests()
                .lock()
                .unwrap()
                .remove(&forward_opaque);
            Ok(Some(
                RemotingCommand::response(response_code::SYSTEM_ERROR, opaque).with_remark(
                    format!("client {client_id} did not answer request code {code}"),
                ),
            ))
        }
    }
}

/// Parsed pieces of a SEND request, before it is written to the store.
struct ParsedSend {
    msg: StoredMessage,
    is_transaction: bool,
    delay_level: i32,
    start_deliver_at: Option<i64>,
}

/// Turn a SEND request into a `StoredMessage` plus the flags the write path
/// needs. Kept separate so a future connection-level batch can reuse it.
#[derive(Default)]
struct SendPropertyFields<'a> {
    reconsume_time: Option<&'a str>,
    max_reconsume_time: Option<&'a str>,
    trans_msg: Option<&'a str>,
    delay: Option<&'a str>,
    start_deliver_time: Option<&'a str>,
    uniq_key: Option<&'a str>,
}

/// Extract all SEND fields in one scan of the properties string. The previous
/// implementation scanned the whole string separately for every field.
fn send_property_fields(properties: &str) -> SendPropertyFields<'_> {
    let mut fields = SendPropertyFields::default();
    for kv in properties.split(mq_protocol::message::PROPERTY_SEPARATOR) {
        let mut it = kv.splitn(2, mq_protocol::message::NAME_VALUE_SEPARATOR);
        let Some(key) = it.next() else {
            continue;
        };
        let Some(value) = it.next() else {
            continue;
        };
        match key {
            "RECONSUME_TIME" if fields.reconsume_time.is_none() => {
                fields.reconsume_time = Some(value);
            }
            "MAX_RECONSUME_TIME" if fields.max_reconsume_time.is_none() => {
                fields.max_reconsume_time = Some(value);
            }
            "TRAN_MSG" if fields.trans_msg.is_none() => {
                fields.trans_msg = Some(value);
            }
            "DELAY" if fields.delay.is_none() => {
                fields.delay = Some(value);
            }
            "__STARTDELIVERTIME" if fields.start_deliver_time.is_none() => {
                fields.start_deliver_time = Some(value);
            }
            "UNIQ_KEY" if fields.uniq_key.is_none() => {
                fields.uniq_key = Some(value);
            }
            _ => {}
        }
    }
    fields
}

fn parse_send_message(req: SendMessageFields, body: bytes::Bytes, store_port: u16) -> ParsedSend {
    let queue_id = if req.queue_id < 0 { 0 } else { req.queue_id };
    // The Java client may fall back to sending a normal message to
    // %RETRY%group when CONSUMER_SEND_MSG_BACK fails. Enforce the
    // retry limit here too, so DLQ still works.
    let mut topic = req.topic;
    let mut reconsume_times = req.reconsume_times;
    let fields = send_property_fields(&req.properties);
    if let Some(v) = fields.reconsume_time {
        if let Ok(n) = v.parse::<i32>() {
            reconsume_times = n;
        }
    }
    let max_reconsume = fields
        .max_reconsume_time
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(16);
    if topic.starts_with("%RETRY%") && reconsume_times > max_reconsume {
        let group = topic.trim_start_matches("%RETRY%").to_string();
        topic = format!("%DLQ%{group}");
        tracing::info!(
            group,
            reconsume_times,
            max_reconsume,
            "retry exhausted, routed to DLQ"
        );
    }
    let is_transaction = fields
        .trans_msg
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let delay_level = fields
        .delay
        .and_then(|v| v.parse::<i32>().ok())
        .unwrap_or(0);
    let start_deliver_at = fields
        .start_deliver_time
        .and_then(|v| v.parse::<i64>().ok());
    let msg = StoredMessage {
        msg_id: fields
            .uniq_key
            .map(str::to_string)
            .unwrap_or_else(new_msg_id),
        topic,
        queue_id,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: req.sys_flag,
        flag: req.flag,
        born_timestamp: req.born_timestamp,
        born_host: [127, 0, 0, 1],
        born_port: 0,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port,
        reconsume_times,
        prepared_transaction_offset: 0,
        body,
        properties: req.properties,
    };
    ParsedSend {
        msg,
        is_transaction,
        delay_level,
        start_deliver_at,
    }
}

/// Finish a SEND: metrics, tracing, audit and the response envelope. Shared by
/// the single-message path so a coalesced path can reuse it.
#[allow(clippy::too_many_arguments)]
async fn finish_send(
    config: &BrokerConfig,
    saved: StoredMessage,
    opaque: i32,
    body_len: u64,
    is_transaction: bool,
    append_elapsed_ms: u64,
    send_started: std::time::Instant,
    parse_us: u64,
    append_us: u64,
) -> mq_common::Result<RemotingCommand> {
    let post_started = std::time::Instant::now();
    if is_transaction {
        if let Some(raft) = &config.raft {
            let command = mq_raft::MessageCommand {
                topic: saved.topic.clone(),
                queue_id: saved.queue_id,
                msg_id: saved.msg_id.clone(),
                body: saved.body.to_vec(),
                properties: saved.properties.clone(),
                deliver_at_ms: None,
                tx_id: Some(saved.msg_id.clone()),
                tx_kind: Some("half".into()),
            };
            raft.write(command).await.map_err(MqError::Store)?;
        }
    }
    config
        .metrics
        .send_total
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    config
        .metrics
        .message_bytes
        .fetch_add(body_len, std::sync::atomic::Ordering::Relaxed);
    if !is_transaction {
        if saved.topic == crate::trace::TRACE_TOPIC
            && config.trace.record_trace_payload(&saved.body)
        {
            // 4.9.8 clients write TraceContext JSON to the trace topic;
            // its beans are indexed here instead of one generic event.
        }
        record_produce_latency(&saved.topic, append_elapsed_ms);
        config.trace.record(
            "send",
            &saved.topic,
            saved.queue_id,
            saved.queue_offset,
            &saved.msg_id,
            None,
        );
        if saved.topic.starts_with("%DLQ%") {
            config.trace.record(
                "dlq",
                &saved.topic,
                saved.queue_id,
                saved.queue_offset,
                &saved.msg_id,
                None,
            );
        }
    }
    if is_transaction {
        config
            .metrics
            .tx_prepare_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        config.trace.record(
            "tx_prepare",
            &saved.topic,
            saved.queue_id,
            saved.queue_offset,
            &saved.msg_id,
            None,
        );
        config
            .metrics
            .tx_pending
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        config.audit.write(
            "tx.prepare",
            serde_json::json!({
            "tx_id": saved.msg_id.clone(),
            "topic": saved.topic.clone(),
            "queue_id": saved.queue_id,
                }),
        );
        if let Some(tc) = &config.tc {
            tc.enqueue(TcOp::Prepare, &saved.msg_id);
        }
    }
    tracing::debug!(
        topic = %saved.topic,
        queue = saved.queue_id,
        offset = saved.queue_offset,
        transaction = is_transaction,
        "message stored"
    );
    let mut resp = RemotingCommand::response(
        if flush_timeout_exceeded(
            config.store.sync_flush(),
            append_elapsed_ms,
            crate::store::BrokerStore::flush_timeout_ms(),
        ) {
            tracing::warn!(
                elapsed_ms = append_elapsed_ms,
                "sync flush exceeded timeout; reporting FLUSH_DISK_TIMEOUT"
            );
            response_code::FLUSH_DISK_TIMEOUT
        } else {
            response_code::SUCCESS
        },
        opaque,
    );
    let transaction_id = if is_transaction {
        Some(saved.msg_id.clone())
    } else {
        None
    };
    SendMessageResponse {
        // 5.x SendResult.msgId is the client uniq id; keep it aligned with the
        // stored message so recall/query use the same key.
        msg_id: saved.msg_id,
        queue_id: saved.queue_id,
        queue_offset: saved.queue_offset,
        transaction_id,
    }
    .apply_owned(&mut resp);
    let post_us = post_started.elapsed().as_micros() as u64;
    config.metrics.observe_send_phase("post", post_us);
    let total_us = send_started.elapsed().as_micros() as u64;
    log_slow_send(
        total_us,
        &saved.topic,
        saved.queue_id,
        parse_us,
        append_us,
        post_us,
    );
    config.metrics.observe_send_latency(total_us);
    Ok(resp)
}

async fn handle_command(
    mut cmd: RemotingCommand,
    config: &BrokerConfig,
    sender: &UnboundedSender<RemotingCommand>,
    peer: SocketAddr,
    principal: Option<&str>,
) -> MqResult<Option<RemotingCommand>> {
    let opaque = cmd.opaque;
    if config.read_only.load(std::sync::atomic::Ordering::Relaxed)
        && matches!(
            cmd.code,
            request_code::SEND_MESSAGE
                | request_code::SEND_MESSAGE_V2
                | request_code::SEND_BATCH_MESSAGE
                | request_code::END_TRANSACTION
        )
    {
        return Ok(Some(
            RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                .with_remark("read-only: namesrv route points to another broker"),
        ));
    }
    if config.broker_is_slave
        && matches!(
            cmd.code,
            request_code::SEND_MESSAGE
                | request_code::SEND_MESSAGE_V2
                | request_code::SEND_BATCH_MESSAGE
                | request_code::END_TRANSACTION
        )
    {
        return Ok(Some(
            RemotingCommand::response(response_code::SLAVE_NOT_AVAILABLE, opaque)
                .with_remark("slave is read-only"),
        ));
    }
    let ext = cmd.ext_fields.as_ref();
    if let Some(policy) = &config.acl_policy {
        let policy = policy.read().unwrap();
        let access_key = ext.and_then(|fields| fields.get("AccessKey"));
        let signature = ext.and_then(|fields| fields.get("Signature"));
        let mtls_subject = if mtls_auth_enabled() && acl2_policy().is_some() {
            principal
        } else {
            None
        };
        let valid = if mtls_subject.is_some() {
            true
        } else {
            match (access_key, signature) {
                (Some(key), Some(signature)) => policy
                    .secret(key)
                    .is_some_and(|secret| acl_signature_valid(secret, ext, &cmd.body, signature)),
                _ => false,
            }
        };
        if !valid {
            config
                .metrics
                .acl_denied_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(Some(
                RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                    .with_remark("invalid AccessKey/Signature"),
            ));
        }
        let subject = mtls_subject.or(access_key.map(|key| key.as_str()));
        if let (Some(subject), Some(policy)) = (subject, acl2_policy()) {
            let target = acl2_target(cmd.code, ext);
            let topic_denied = target.is_some_and(|(action, topic)| {
                policy.evaluate(
                    subject,
                    &mq_auth::Resource::Topic(topic.to_string()),
                    action,
                ) == mq_auth::Decision::Deny
            });
            let group_denied = target.is_some_and(|(action, _)| {
                action == mq_auth::Action::Subscribe
                    && policy.has_group_rules(subject)
                    && ext
                        .and_then(|fields| fields.get("consumerGroup").or_else(|| fields.get("a")))
                        .is_some_and(|group| {
                            policy.evaluate(
                                subject,
                                &mq_auth::Resource::Group(group.clone()),
                                mq_auth::Action::Subscribe,
                            ) == mq_auth::Decision::Deny
                        })
            });
            let admin_denied = target.is_none()
                && if mtls_subject.is_some() {
                    policy.evaluate(subject, &mq_auth::Resource::Cluster, mq_auth::Action::Admin)
                        != mq_auth::Decision::Allow
                } else {
                    policy.has_admin_rules(subject)
                        && policy.evaluate(
                            subject,
                            &mq_auth::Resource::Cluster,
                            mq_auth::Action::Admin,
                        ) == mq_auth::Decision::Deny
                };
            if topic_denied || group_denied || admin_denied {
                config
                    .metrics
                    .acl_denied_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(Some(
                    RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                        .with_remark("ACL 2.0 denied"),
                ));
            }
        }
        // 4.9.8 admin-only broker-management commands.
        const ADMIN_COMMANDS: [i32; 18] = [
            17,  // UPDATE_AND_CREATE_TOPIC
            215, // DELETE_TOPIC_IN_BROKER
            200, // UPDATE_AND_CREATE_SUBSCRIPTIONGROUP
            207, // DELETE_SUBSCRIPTIONGROUP
            26,  // GET_BROKER_CONFIG
            25,  // UPDATE_BROKER_CONFIG
            306, // CLEAN_EXPIRED_CONSUMEQUEUE
            205, // WIPE_WRITE_PERM_OF_BROKER
            314, // CLONE_GROUP_OFFSET
            100, // PUT_KV_CONFIG
            102, // DELETE_KV_CONFIG
            52,  // GET_BROKER_CLUSTER_ACL_INFO
            220, // RESET_CONSUMER_CLIENT_OFFSET
            305, // GET_CONSUMER_STATUS
            315, // VIEW_BROKER_STATS_DATA
            317, // GET_BROKER_CONSUME_STATS
            328, // GET_ALL_PRODUCER_INFO
            27,  // TRIGGER_DELETE_FILES
        ];
        if ADMIN_COMMANDS.contains(&cmd.code) && !policy.is_admin(subject.unwrap_or_default()) {
            return Ok(Some(
                RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                    .with_remark("admin permission required"),
            ));
        }
        if mtls_subject.is_none() {
            let topic = ext
                .and_then(|fields| match cmd.code {
                    request_code::SEND_MESSAGE_V2 | request_code::SEND_BATCH_MESSAGE => {
                        fields.get("b").or_else(|| fields.get("topic"))
                    }
                    _ => fields.get("topic"),
                })
                .map(String::as_str)
                .unwrap_or("");
            let action = match cmd.code {
                request_code::SEND_MESSAGE
                | request_code::SEND_MESSAGE_V2
                | request_code::SEND_BATCH_MESSAGE => Some("WRITE"),
                request_code::PULL_MESSAGE => Some("READ"),
                request_code::QUERY_MESSAGE => Some("READ"),
                request_code::SEARCH_OFFSET_BY_TIMESTAMP => Some("READ"),
                request_code::GET_EARLIEST_MSG_STORETIME => Some("READ"),
                request_code::VIEW_MESSAGE_BY_ID => Some("READ"),
                _ => None,
            };
            if let Some(action) = action {
                let peer_ip = peer.ip().to_string();
                if !policy.allows(
                    access_key.map(String::as_str).unwrap_or_default(),
                    topic,
                    action,
                    &peer_ip,
                ) {
                    config
                        .metrics
                        .acl_denied_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Ok(Some(
                        RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                            .with_remark(format!("ACL permission denied for topic {topic}")),
                    ));
                }
                if action == "READ" {
                    let group = ext
                        .and_then(|fields| {
                            fields.get("consumerGroup").or_else(|| fields.get("group"))
                        })
                        .map(String::as_str)
                        .unwrap_or("");
                    if !policy.allows_group(
                        access_key.map(String::as_str).unwrap_or_default(),
                        topic,
                        group,
                        action,
                        &peer_ip,
                    ) {
                        config
                            .metrics
                            .acl_denied_total
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return Ok(Some(
                            RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                                .with_remark(format!("ACL permission denied for group {group}")),
                        ));
                    }
                }
            }
        }
    } else if !config.acl_secrets.is_empty() {
        let access_key = ext.and_then(|fields| fields.get("AccessKey"));
        let signature = ext.and_then(|fields| fields.get("Signature"));
        let valid = match (access_key, signature) {
            (Some(key), Some(signature)) => {
                if let Some(secret) = config.acl_secrets.get(key) {
                    let mut values = String::new();
                    if let Some(fields) = ext {
                        let mut sorted: Vec<_> = fields.iter().collect();
                        sorted.sort_by(|a, b| a.0.cmp(b.0));
                        for (name, value) in sorted {
                            if name != "Signature" {
                                values.push_str(value);
                            }
                        }
                    }
                    let expected = crate::hmac::rocketmq_signature(secret, &values, &cmd.body);
                    expected.as_bytes() == signature.as_bytes()
                } else {
                    false
                }
            }
            _ => false,
        };
        if !valid {
            config
                .metrics
                .acl_denied_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(Some(
                RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                    .with_remark("invalid AccessKey/Signature"),
            ));
        }
    } else if !config.acl_keys.is_empty() {
        let allowed = ext
            .and_then(|fields| fields.get("AccessKey"))
            .is_some_and(|key| config.acl_keys.iter().any(|allowed| allowed == key));
        if !allowed {
            return Ok(Some(
                RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                    .with_remark("access key is missing or not allowed"),
            ));
        }
    }

    // Per-topic write permission (independent of ACL configuration).
    if matches!(
        cmd.code,
        request_code::SEND_MESSAGE
            | request_code::SEND_MESSAGE_V2
            | request_code::SEND_BATCH_MESSAGE
    ) {
        let perm_topic = ext
            .and_then(|fields| match cmd.code {
                request_code::SEND_MESSAGE_V2 | request_code::SEND_BATCH_MESSAGE => {
                    fields.get("b").or_else(|| fields.get("topic"))
                }
                _ => fields.get("topic"),
            })
            .map(String::as_str)
            .or_else(|| cmd.fast_send_ref().map(|req| req.topic.as_str()))
            .unwrap_or("");
        if !perm_topic.is_empty() && config.store.topic_perm(perm_topic) & 2 == 0 {
            return Ok(Some(
                RemotingCommand::response(response_code::NO_PERMISSION, opaque)
                    .with_remark(format!("topic {perm_topic} is read-only")),
            ));
        }
    }
    if cmd.code == request_code::END_TRANSACTION {
        tracing::info!(?ext, "END_TRANSACTION request received");
    }
    match cmd.code {
        request_code::SEND_MESSAGE | request_code::SEND_MESSAGE_V2 => {
            let send_started = std::time::Instant::now();
            let Some(_inflight) = InflightGuard::acquire() else {
                return Ok(Some(RemotingCommand::response(
                    response_code::SYSTEM_BUSY,
                    opaque,
                )));
            };
            let mut req = match cmd.take_fast_send() {
                Some(req) => req,
                None => SendMessageFields::from_ext_owned(
                    &mut cmd.ext_fields,
                    cmd.code == request_code::SEND_MESSAGE_V2,
                )?,
            };
            // Negative queue ids select the first queue, matching the range check
            // below; without this the store would reject the raw -1 value.
            let queue_id = if req.queue_id < 0 { 0 } else { req.queue_id };
            req.queue_id = queue_id;
            // Answer an out-of-range queue instead of failing the store write:
            // a closed connection makes 4.9.8 clients wait for their send timeout.
            // Hot path: use the physical pool limit (lock-free atomic load).
            // Per-topic read/write limits are enforced by the advertised route;
            // avoiding the map read here matters for 8-thread send throughput.
            let queue_limit = config.store.queue_nums().max(1);
            if queue_id >= queue_limit {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque).with_remark(
                        format!(
                            "queue id {queue_id} out of range for topic {} (queues={})",
                            req.topic,
                            queue_limit
                        ),
                    ),
                ));
            }
            let body_len = cmd.body.len() as u64;
            let ParsedSend {
                mut msg,
                is_transaction,
                delay_level,
                start_deliver_at,
            } = parse_send_message(req, cmd.body, config.store_port);
            // 4.9.8 checks these in msgContentCheck/msgCheck: a topic longer than
            // 127 bytes and a properties string longer than 32 KiB are illegal.
            if msg.topic.len() > 127 {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque)
                        .with_remark(format!("message topic length too long {}", msg.topic.len())),
                ));
            }
            if msg.properties.len() > 32767 {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque).with_remark(
                        format!(
                            "message properties length too long {}",
                            msg.properties.len()
                        ),
                    ),
                ));
            }
            if topic_message_type_conflict(config, &msg) {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque).with_remark(
                        format!(
                            "message type not match with topic message type, topic={}",
                            msg.topic
                        ),
                    ),
                ));
            }
            if config.store.is_priority_topic(&msg.topic) {
                if let Some(priority) = mq_protocol::message::property_value(
                    &msg.properties,
                    "_SYS_MSG_PRIORITY_",
                )
                .and_then(|value| value.parse::<i32>().ok())
                {
                    let (read_queue_nums, write_queue_nums) =
                        config.store.topic_queue_nums(&msg.topic);
                    msg.queue_id = priority.clamp(
                        0,
                        read_queue_nums.max(write_queue_nums).max(1) - 1,
                    );
                }
            }
            // 4.9.8 request-reply: the requester sets REPLY_TO_CLIENT; the broker
            // then stamps CLUSTER on the message so the responder can build the
            // %REPLY%<cluster> reply topic (MessageUtil.createReplyMessage).
            add_reply_cluster_property(&mut msg, &config.cluster);
            let parse_us = send_started.elapsed().as_micros() as u64;
            config.metrics.observe_send_phase("parse", parse_us);
            let append_started = std::time::Instant::now();
            let saved = if is_transaction {
                config.store.prepare_half(msg)?
            } else {
                let now = mq_common::now_ms();
                let start_deliver = start_deliver_at.filter(|t| *t > now).map(|t| t - now);
                if let Some(delay_ms) = start_deliver.or_else(|| delay_level_ms(delay_level)) {
                    let at = now + delay_ms;
                    if let Some(raft) = &config.raft {
                        let command = mq_raft::MessageCommand {
                            topic: msg.topic.clone(),
                            queue_id: msg.queue_id,
                            msg_id: msg.msg_id.clone(),
                            body: msg.body.to_vec(),
                            properties: msg.properties.clone(),
                            deliver_at_ms: Some(at.max(0) as u64),
                            tx_id: None,
                            tx_kind: None,
                        };
                        raft.write(command).await.map_err(MqError::Store)?;
                        let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                        SendMessageResponse {
                            msg_id: offset_msg_id(config.store_port, 0),
                            queue_id: 0,
                            queue_offset: 0,
                            transaction_id: None,
                        }
                        .apply(&mut resp);
                        return Ok(Some(resp));
                    }
                    let msg_id = msg.msg_id.clone();
                    let topic = msg.topic.clone();
                    config.store.schedule_delay(msg, at);
                    tracing::info!(topic = %topic, msg_id, delay_ms, "delayed message scheduled");
                    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                    SendMessageResponse {
                        msg_id: msg_id.clone(),
                        queue_id: 0,
                        queue_offset: 0,
                        transaction_id: None,
                    }
                    .apply(&mut resp);
                    return Ok(Some(resp));
                }
                if config.raft.is_some() {
                    let command = mq_raft::MessageCommand {
                        topic: msg.topic.clone(),
                        queue_id: msg.queue_id,
                        msg_id: msg.msg_id.clone(),
                        body: msg.body.to_vec(),
                        properties: msg.properties.clone(),
                        deliver_at_ms: None,
                        tx_id: None,
                        tx_kind: None,
                    };
                    raft_write(config, command).await?;
                    tracing::debug!(msg_id = %msg.msg_id, "raft write committed");
                    if !wait_applied_enabled() {
                        msg
                    } else {
                        wait_applied(&config.store, &msg.msg_id)
                            .await
                            .ok_or_else(|| {
                                MqError::Store("raft applied message not found".into())
                            })?
                    }
                } else if let Some(addr) = config.dledger_append.clone() {
                    {
                        let payload = msg.encode();
                        let group = config.dledger_group.clone();
                        let self_id = config.dledger_self_id.clone();
                        let mut leader_addr = config.dledger_leader_addr.clone();
                        let mut leader_id = config.dledger_leader_id.clone();
                        if leader_addr.is_none() {
                            if let Some(auto) = &config.dledger_auto_leader {
                                if let Some((id, address)) = auto.lock().unwrap().clone() {
                                    leader_id = Some(id);
                                    leader_addr = Some(address);
                                }
                            }
                        }
                        tokio::task::spawn_blocking(move || {
                            match dledger_append_rpc(&addr, &group, &self_id, &payload) {
                                Ok(()) => Ok(()),
                                Err(first) => match leader_addr {
                                    Some(leader) if leader != addr => {
                                        let target_id =
                                            leader_id.unwrap_or_else(|| self_id.clone());
                                        dledger_append_rpc(&leader, &group, &target_id, &payload)
                                    }
                                    _ => Err(first),
                                },
                            }
                        })
                        .await
                        .map_err(|err| MqError::Store(err.to_string()))?
                        .map_err(MqError::Store)?;
                    }
                    wait_applied(&config.store, &msg.msg_id)
                        .await
                        .ok_or_else(|| MqError::Store("DLedger applied message not found".into()))?
                } else {
                    let bind_topic = msg.topic.clone();
                    let lite_shadow = build_lite_shadow(&msg);
                    let saved = config.store.append(msg)?;
                    if let Some(shadow) = lite_shadow {
                        if let Err(err) = config.store.append(shadow) {
                            tracing::warn!(topic = %bind_topic, %err, "remoting lite LMQ multi-dispatch failed");
                        }
                    }
                    config.delivery_notify.notify_waiters();
                    saved
                }
            };
            let append_us = append_started.elapsed().as_micros() as u64;
            config.metrics.observe_send_phase("append", append_us);
            let append_elapsed_ms = append_started.elapsed().as_millis() as u64;
            let resp = finish_send(
                config,
                saved,
                opaque,
                body_len,
                is_transaction,
                append_elapsed_ms,
                send_started,
                parse_us,
                append_us,
            )
            .await?;
            Ok(Some(resp))
        }
        request_code::SEND_BATCH_MESSAGE => {
            let Some(_inflight) = InflightGuard::acquire() else {
                return Ok(Some(RemotingCommand::response(
                    response_code::SYSTEM_BUSY,
                    opaque,
                )));
            };
            let req = SendMessageRequest::from_ext(ext, true)?;
            // 4.9.8 checkMessages rejects a batch whose body exceeds maxMessageSize
            // (4 MiB); single sends rely on the client's own limit, as upstream does.
            if cmd.body.len() > 4 * 1024 * 1024 {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque)
                        .with_remark(format!("batch body length too long {}", cmd.body.len())),
                ));
            }
            if req.topic.len() > 127 {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque)
                        .with_remark(format!("message topic length too long {}", req.topic.len())),
                ));
            }
            let queue_id = if req.queue_id < 0 { 0 } else { req.queue_id };
            let mut pos = 0usize;
            let mut decoded: Vec<StoredMessage> = Vec::new();
            while pos < cmd.body.len() {
                let (batch_msg, used) =
                    mq_protocol::message::decode_batch_message(&cmd.body[pos..])?;
                pos += used;
                decoded.push(StoredMessage {
                    msg_id: mq_protocol::message::property_value(&batch_msg.properties, "UNIQ_KEY")
                        .unwrap_or_else(new_msg_id),
                    topic: req.topic.clone(),
                    queue_id,
                    queue_offset: 0,
                    physical_offset: 0,
                    sys_flag: 0,
                    flag: batch_msg.flag,
                    born_timestamp: mq_common::now_ms(),
                    born_host: [127, 0, 0, 1],
                    born_port: 0,
                    store_timestamp: mq_common::now_ms(),
                    store_host: [127, 0, 0, 1],
                    store_port: config.store_port,
                    reconsume_times: 0,
                    prepared_transaction_offset: 0,
                    body: batch_msg.body,
                    properties: batch_msg.properties,
                });
            }
            if decoded.is_empty() {
                return Err(MqError::Protocol("empty batch message".into()));
            }
            if let Some(conflict) = decoded
                .iter()
                .find(|msg| topic_message_type_conflict(config, msg))
            {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque).with_remark(
                        format!(
                            "message type not match with topic message type, topic={}",
                            conflict.topic
                        ),
                    ),
                ));
            }
            for msg in &mut decoded {
                if config.store.topic_message_type(&msg.topic) == "PRIORITY" {
                    if let Some(priority) = mq_protocol::message::property_value(
                        &msg.properties,
                        "_SYS_MSG_PRIORITY_",
                    )
                    .and_then(|value| value.parse::<i32>().ok())
                    {
                        let (read_queue_nums, write_queue_nums) =
                            config.store.topic_queue_nums(&msg.topic);
                        msg.queue_id = priority.clamp(
                            0,
                            read_queue_nums.max(write_queue_nums).max(1) - 1,
                        );
                    }
                }
            }
            if let Some(long) = decoded.iter().find(|msg| msg.properties.len() > 32767) {
                return Ok(Some(
                    RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque).with_remark(
                        format!(
                            "message properties length too long {}",
                            long.properties.len()
                        ),
                    ),
                ));
            }
            if let Some(raft) = &config.raft {
                let commands = decoded
                    .iter()
                    .map(|msg| mq_raft::MessageCommand {
                        topic: msg.topic.clone(),
                        queue_id: msg.queue_id,
                        msg_id: msg.msg_id.clone(),
                        body: msg.body.to_vec(),
                        properties: msg.properties.clone(),
                        deliver_at_ms: None,
                        tx_id: None,
                        tx_kind: None,
                    })
                    .collect();
                raft.write_batch(commands).await.map_err(MqError::Store)?;
            }
            if config.raft.is_some() {
                if let Some(last_id) = decoded.last().map(|msg| msg.msg_id.clone()) {
                    wait_applied(&config.store, &last_id).await.ok_or_else(|| {
                        MqError::Store("raft applied batch message not found".into())
                    })?;
                }
            }
            let count = decoded.len() as u64;
            let mut last: Option<crate::store::MessageMeta> = None;
            for msg in decoded {
                let saved = if config.raft.is_some() {
                    config
                        .store
                        .message_meta_by_id(&msg.msg_id)
                        .ok_or_else(|| {
                            MqError::Store("raft applied batch message not found".into())
                        })?
                } else {
                    {
                        let bind_topic = msg.topic.clone();
                        let lite_shadow = build_lite_shadow(&msg);
                        let saved = config.store.append(msg)?;
                        if let Some(shadow) = lite_shadow {
                            if let Err(err) = config.store.append(shadow) {
                                tracing::warn!(
                                    topic = %bind_topic,
                                    %err,
                                    "remoting batch lite LMQ multi-dispatch failed"
                                );
                            }
                        }
                        config.delivery_notify.notify_waiters();
                        crate::store::MessageMeta::from(saved)
                    }
                };
                config.trace.record(
                    "send",
                    &saved.topic,
                    saved.queue_id,
                    saved.queue_offset,
                    &saved.msg_id,
                    None,
                );
                last = Some(saved);
            }
            let saved = last.unwrap();
            config
                .metrics
                .send_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            config
                .metrics
                .message_bytes
                .fetch_add(cmd.body.len() as u64, std::sync::atomic::Ordering::Relaxed);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            SendMessageResponse {
                msg_id: offset_msg_id(config.store_port, saved.physical_offset.max(0) as u64),
                queue_id: saved.queue_id,
                queue_offset: saved.queue_offset,
                transaction_id: None,
            }
            .apply(&mut resp);
            tracing::debug!(count, queue = queue_id, "batch message appended");
            Ok(Some(resp))
        }
        request_code::QUERY_MESSAGE => {
            tracing::debug!(?ext, "query message request");
            let req = QueryMessageRequest::from_ext(ext)?;
            let max = req.max_num.clamp(1, 1024) as usize;
            let mut msgs = if !req.key.is_empty() {
                config.store.query_by_key(&req.topic, &req.key, max)?
            } else {
                // Time-only queries use the bounded queue scan below: an
                // IndexFile time scan walks every entry and can exceed the
                // client's 3s timeout on a cold index.
                Vec::new()
            };
            msgs.retain(|m| {
                if m.topic != req.topic {
                    return false;
                }
                req.key.is_empty()
                    || mq_protocol::message::property_value(&m.properties, "KEYS")
                        .is_some_and(|keys| keys.split(' ').any(|key| key == req.key))
            });
            if msgs.is_empty()
                && req.key.is_empty()
                && (req.begin_timestamp > 0 || req.end_timestamp > 0)
            {
                // IndexFile time scans are O(index entries); fall back to a
                // bounded queue scan so small queries stay responsive.
                let from = if req.begin_timestamp > 0 {
                    req.begin_timestamp
                } else {
                    i64::MIN
                };
                let to = if req.end_timestamp > 0 {
                    req.end_timestamp
                } else {
                    i64::MAX
                };
                for queue in 0..config.store.topic_queue_nums(&req.topic).0 {
                    if msgs.len() >= max {
                        break;
                    }
                    if let Ok((raw, _, _)) = config.store.read(&req.topic, queue, 0, max) {
                        for msg in raw {
                            if msg.store_timestamp >= from
                                && msg.store_timestamp <= to
                                && msgs.len() < max
                            {
                                msgs.push(msg);
                            }
                        }
                    }
                }
            }
            let mut body = Vec::new();
            for m in &msgs {
                body.extend_from_slice(&m.encode());
            }
            tracing::debug!(
                count = msgs.len(),
                from = req.begin_timestamp,
                to = req.end_timestamp,
                "query message result"
            );
            let (index_phy, index_ts) = config.store.index_last_update();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            QueryMessageResponse {
                index_last_update_phy_offset: index_phy,
                index_last_update_timestamp: if index_ts > 0 {
                    index_ts
                } else {
                    mq_common::now_ms()
                },
            }
            .apply(&mut resp);
            resp.body = bytes::Bytes::from(body);
            tracing::debug!(
                code = resp.code,
                body_len = resp.body.len(),
                "query response prepared"
            );
            tracing::debug!(
                topic = %req.topic,
                key = %req.key,
                count = msgs.len(),
                "query message served"
            );
            Ok(Some(resp))
        }
        request_code::GET_TIMER_CHECK_POINT => Ok(Some(handle_timer_checkpoint(opaque))),
        request_code::SWITCH_TIMER_ENGINE => Ok(Some(handle_switch_timer_engine(ext, opaque))),
        request_code::GET_TIMER_METRICS => Ok(Some(handle_timer_metrics(opaque))),
        request_code::SET_MESSAGE_REQUEST_MODE => Ok(Some(handle_set_message_request_mode(
            config, &cmd.body, opaque,
        )?)),
        request_code::LITE_SUBSCRIPTION_CTL => Ok(Some(handle_lite_subscription_ctl(
            config, &cmd.body, opaque,
        )?)),
        request_code::GET_LITE_GROUP_INFO => {
            Ok(Some(handle_get_lite_group_info(config, &cmd.body, opaque)))
        }
        request_code::GET_LITE_CLIENT_INFO => {
            Ok(Some(handle_get_lite_client_info(&cmd.body, opaque)))
        }
        request_code::GET_BROKER_LITE_INFO => {
            Ok(Some(handle_get_broker_lite_info(config, opaque)))
        }
        request_code::GET_LITE_TOPIC_INFO => {
            Ok(Some(handle_get_lite_topic_info(config, &cmd.body, opaque)))
        }
        request_code::GET_ALL_MESSAGE_REQUEST_MODE => {
            Ok(Some(handle_get_message_request_mode(opaque)))
        }
        request_code::POP_MESSAGE => Ok(Some(handle_pop_message(config, ext, opaque).await?)),
        request_code::NOTIFICATION => Ok(Some(handle_notification(config, ext, opaque)?)),
        request_code::POLLING_INFO => Ok(Some(handle_polling_info(config, ext, opaque)?)),
        request_code::POP_LITE_MESSAGE => {
            Ok(Some(handle_pop_lite_message(config, ext, opaque).await?))
        }
        request_code::ACK_LITE_MESSAGE => Ok(Some(handle_ack_lite_message(config, ext, opaque)?)),
        request_code::RECALL_MESSAGE => Ok(Some(handle_recall_message(config, ext, opaque)?)),
        request_code::ACK_MESSAGE => Ok(Some(handle_pop_ack(config, ext, opaque)?)),
        request_code::BATCH_ACK_MESSAGE => Ok(Some(handle_batch_ack(config, &cmd.body, opaque)?)),
        request_code::CHANGE_MESSAGE_INVISIBLE_TIME => {
            Ok(Some(handle_pop_change_invisible(config, ext, opaque)?))
        }
        request_code::PULL_MESSAGE | request_code::LITE_PULL_MESSAGE => {
            let req = PullMessageRequest::from_ext(ext)?;
            if !req.consumer_group.is_empty()
                && config
                    .store
                    .group_forbidden(&req.consumer_group, &req.topic)
            {
                return Ok(Some(
                    RemotingCommand::response(response_code::NO_PERMISSION, opaque).with_remark(
                        format!(
                            "the consumer group[{}] is forbidden for topic[{}]",
                            req.consumer_group, req.topic
                        ),
                    ),
                ));
            }
            if !req.consumer_group.is_empty()
                && !config.store.group_consume_enabled(&req.consumer_group)
            {
                return Ok(Some(
                    RemotingCommand::response(response_code::NO_PERMISSION, opaque).with_remark(
                        format!(
                            "subscription group no permission, {}",
                            req.consumer_group
                        ),
                    ),
                ));
            }
            // 4.9.8 answers TopIC_NOT_EXIST when the topic has no config; it does
            // not auto-create a topic from a pull.
            if !config.store.topic_exists(&req.topic) {
                return Ok(Some(
                    RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque).with_remark(
                        format!("topic[{}] not exist, apply first please!", req.topic),
                    ),
                ));
            }
            // 4.9.8 piggybacks an async offset commit on pull requests: commit
            // the header value for clustered consumers (broadcast consumers keep
            // offsets locally).
            if req.commit_offset > 0
                && !req.consumer_group.is_empty()
                && !config.store.is_broadcast_consumer(&req.consumer_group)
            {
                config.store.update_offset(
                    &req.consumer_group,
                    &req.topic,
                    req.queue_id,
                    req.commit_offset,
                );
            }
            if config.broker_is_slave && !config.slave_read_enable {
                let min_offset = config.store.min_offset(&req.topic, req.queue_id);
                let max_offset = config.store.max_offset(&req.topic, req.queue_id);
                let next_begin = req.queue_offset.clamp(min_offset, max_offset);
                return Ok(Some(pull_response(
                    response_code::PULL_RETRY_IMMEDIATELY,
                    opaque,
                    next_begin,
                    min_offset,
                    max_offset,
                    0,
                )));
            }
            let max = req.max_msg_nums.clamp(1, 1024) as usize;
            // RocketMQ returns PULL_OFFSET_MOVED when the requested offset fell
            // out of [minOffset, maxOffset] (retention trimmed it, or the client
            // is far past the end); the client then resets to the returned
            // nextBeginOffset. Asking exactly at maxOffset is a normal
            // PULL_NOT_FOUND, matching PullMessageProcessor.
            let min_offset = config.store.min_offset(&req.topic, req.queue_id);
            let max_before = config.store.max_offset(&req.topic, req.queue_id);
            if req.queue_offset < min_offset || req.queue_offset > max_before {
                let next_begin = if req.queue_offset < min_offset {
                    min_offset
                } else {
                    max_before
                };
                tracing::info!(
                    topic = %req.topic,
                    queue = req.queue_id,
                    request_offset = req.queue_offset,
                    next_begin,
                    min_offset,
                    max_offset = max_before,
                    "pull offset moved"
                );
                if !config.broker_is_slave {
                    record_offset_moved_event(
                        config,
                        &req.consumer_group,
                        &req.topic,
                        req.queue_id,
                        req.queue_offset,
                        next_begin,
                    );
                }
                return Ok(Some(pull_response(
                    response_code::PULL_OFFSET_MOVED,
                    opaque,
                    next_begin,
                    min_offset,
                    max_before,
                    0,
                )));
            }
            let pull_started = std::time::Instant::now();
            let (mut raw, mut next, mut max_offset) =
                config
                    .store
                    .read(&req.topic, req.queue_id, req.queue_offset, max)?;
            record_consumed(&req.consumer_group, &req.topic, raw.len());
            record_topic_get(
                &req.topic,
                raw.len(),
                raw.iter().map(|message| message.body.len() as u64).sum(),
            );
            record_consume_latency(
                &req.consumer_group,
                &req.topic,
                pull_started.elapsed().as_millis() as u64,
            );
            // Push consumers ask the broker to suspend when there is no data.
            // R2 caps the hold at 1s so a slow/closed client does not pin a task
            // forever; the production long-polling service uses a proper
            // per-queue wait list.
            if raw.is_empty() && req.suspend_timeout_millis > 0 {
                let wait = poll_wait_ms(req.suspend_timeout_millis, long_poll_max_ms());
                let _ = timeout(Duration::from_millis(wait), config.store.wait_for_message()).await;
                let again = config
                    .store
                    .read(&req.topic, req.queue_id, req.queue_offset, max)?;
                raw = again.0;
                next = again.1;
                max_offset = again.2;
            }
            let raw_len = raw.len();
            let stored_sub = config.store.subscription(&req.consumer_group, &req.topic);
            let subscription = req
                .subscription
                .clone()
                .or_else(|| stored_sub.as_ref().map(|(s, _)| s.clone()));
            let expression_type = req
                .expression_type
                .clone()
                .or_else(|| stored_sub.map(|(_, t)| t));
            let msgs: Vec<_> = raw
                .into_iter()
                .filter(|m| {
                    if expression_type.as_deref() == Some("SQL92") {
                        crate::filter::matches_sql92(
                            &m.properties,
                            subscription.as_deref().unwrap_or(""),
                        )
                    } else {
                        tag_matches(&m.properties, subscription.as_deref())
                    }
                })
                .collect();
            for msg in &msgs {
                config.trace.record(
                    "pull",
                    &msg.topic,
                    msg.queue_id,
                    msg.queue_offset,
                    &msg.msg_id,
                    Some(&req.consumer_group),
                );
            }
            let code = pull_result_code(raw_len, msgs.len());
            config
                .metrics
                .pull_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if msgs.is_empty() {
                config
                    .metrics
                    .pull_empty_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            } else {
                config
                    .metrics
                    .deliver_messages
                    .fetch_add(msgs.len() as u64, std::sync::atomic::Ordering::Relaxed);
            }
            let next_begin = next + raw_len as i64;
            let suggest = pull_suggest_broker_id(
                next_begin,
                max_offset,
                config.slave_read_enable,
                config.which_broker_when_consume_slowly,
            );
            let mut resp = pull_response(code, opaque, next_begin, min_offset, max_offset, suggest);
            let mut body = Vec::new();
            for m in &msgs {
                body.extend_from_slice(&m.encode());
            }
            resp.body = bytes::Bytes::from(body);
            tracing::debug!(
                topic = %req.topic,
                queue = req.queue_id,
                offset = req.queue_offset,
                count = msgs.len(),
                "pull served"
            );
            Ok(Some(resp))
        }
        request_code::QUERY_CONSUMER_OFFSET => {
            let req = QueryConsumerOffsetRequest::from_ext(ext)?;
            let group = &req.consumer_group;
            let topic = &req.topic;
            let offset = config.store.try_query_offset(group, topic, req.queue_id);
            tracing::info!(
                group = %req.consumer_group,
                topic = %req.topic,
                queue = req.queue_id,
                offset = ?offset,
                "offset queried"
            );
            match offset {
                Some(offset) => {
                    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                    resp.put_ext("offset", offset.to_string());
                    Ok(Some(resp))
                }
                // 4.9.8: with no stored offset, answer 0 when the queue has no
                // data reachable from offset 0 (empty topic / expired data);
                // otherwise QUERY_NOT_FOUND so the client applies its
                // CONSUME_FROM_LAST/FIRST policy. Returning SUCCESS+0 for a queue
                // that still holds offset 0 made new groups replay history.
                None => {
                    let min_offset = config.store.min_offset(topic, req.queue_id);
                    let max_offset = config.store.max_offset(topic, req.queue_id);
                    if min_offset <= 0 && max_offset == 0 {
                        let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                        resp.put_ext("offset", "0");
                        Ok(Some(resp))
                    } else {
                        Ok(Some(RemotingCommand::response(
                            response_code::QUERY_NOT_FOUND,
                            opaque,
                        )))
                    }
                }
            }
        }
        request_code::UPDATE_CONSUMER_OFFSET => {
            let group = get(ext, "consumerGroup")?;
            let topic = get(ext, "topic")?;
            let queue_id: i32 = get(ext, "queueId")?
                .parse()
                .map_err(|e| MqError::Protocol(format!("bad queueId: {e}")))?;
            let commit_offset: i64 = get(ext, "commitOffset")?
                .parse()
                .map_err(|e| MqError::Protocol(format!("bad commitOffset: {e}")))?;
            if !config.store.is_broadcast_consumer(group) {
                config
                    .store
                    .update_offset(group, topic, queue_id, commit_offset);
            }
            tracing::info!(
                group,
                topic,
                queue = queue_id,
                offset = commit_offset,
                "offset updated"
            );
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::RESET_CONSUMER_CLIENT_OFFSET => {
            let group = request_field(ext, &cmd.body, "consumerGroup");
            let topic = request_field(ext, &cmd.body, "topic");
            let queue_id = request_field(ext, &cmd.body, "queueId")
                .parse::<i32>()
                .unwrap_or(-1);
            let explicit_offset = request_field(ext, &cmd.body, "resetOffset")
                .parse::<i64>()
                .or_else(|_| request_field(ext, &cmd.body, "commitOffset").parse::<i64>())
                .ok();
            let timestamp = request_field(ext, &cmd.body, "timestamp")
                .parse::<i64>()
                .ok()
                .filter(|value| *value >= 0);
            if group.is_empty() || topic.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("consumerGroup and topic are required"),
                ));
            }
            let queues: Vec<i32> = if queue_id >= 0 {
                vec![queue_id]
            } else {
                (0..config.store.topic_queue_nums(&topic).0).collect()
            };
            // 4.9.8 resetOffsetByTime: when no explicit offset is given, resolve
            // the timestamp to the first offset at/after it per queue.
            let mut last = 0i64;
            for queue in queues {
                let offset = match explicit_offset {
                    Some(offset) => offset,
                    None => match timestamp {
                        Some(ts) => config.store.offset_by_timestamp(&topic, queue, ts),
                        None => 0,
                    },
                };
                last = offset;
                config.store.update_offset(&group, &topic, queue, offset);
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_remark(
                    if explicit_offset.is_some() {
                        format!("reset {group}/{topic} to {last}")
                    } else if timestamp.is_some() {
                        format!("reset {group}/{topic} to timestamp {last}")
                    } else {
                        format!("reset {group}/{topic} to 0")
                    },
                ),
            ))
        }
        request_code::INVOKE_BROKER_TO_RESET_OFFSET => {
            // 4.9.8 `ResetOffsetRequestHeader`: topic/group/timestamp/force.
            // `mqadmin resetOffsetByTime -f` reaches this branch; the broker moves
            // every queue of the topic to the offset that matches the timestamp.
            let group = request_field(ext, &cmd.body, "group");
            let topic = request_field(ext, &cmd.body, "topic");
            let timestamp = request_field(ext, &cmd.body, "timestamp")
                .parse::<i64>()
                .unwrap_or(-1);
            if group.is_empty() || topic.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("group and topic are required"),
                ));
            }
            let broker = serde_json::to_string(&config.broker_name).unwrap_or_default();
            let topic_json = serde_json::to_string(&topic).unwrap_or_default();
            let queues = config.store.topic_queue_nums(&topic).0;
            let mut entries = Vec::new();
            for queue_id in 0..queues {
                let offset = if timestamp <= 0 {
                    0
                } else {
                    config
                        .store
                        .offset_by_timestamp(&topic, queue_id, timestamp)
                };
                config.store.update_offset(&group, &topic, queue_id, offset);
                entries.push(format!(
                    "{{\"brokerName\":{broker},\"queueId\":{queue_id},\"topic\":{topic_json}}}:{offset}"
                ));
            }
            // 4.9.8 `ResetOffsetBody`: the admin client decodes the body and throws
            // when it is absent, so return the per-queue offset table.
            let body = format!("{{\"offsetTable\":{{{}}}}}", entries.join(","));
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(body),
            ))
        }
        request_code::INVOKE_BROKER_TO_GET_CONSUMER_STATUS => {
            // 4.9.8 admin `consumerStatus`: the broker asks every consumer of the
            // group with GET_CONSUMER_STATUS_FROM_CLIENT (221) and aggregates the
            // per-queue offsets into GetConsumerStatusBody.
            let mut group = request_field(ext, &cmd.body, "group");
            if group.is_empty() {
                group = request_field(ext, &cmd.body, "consumerGroup");
            }
            let topic = request_field(ext, &cmd.body, "topic");
            if group.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark("group is required"),
                ));
            }
            let clients = config.store.consumer_ids(&group);
            if clients.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark(format!("the consumer group[{group}] not online")),
                ));
            }
            let mut consumer_table = serde_json::Map::new();
            let mut merged_table = serde_json::Map::new();
            for client_id in clients {
                let mut forward =
                    RemotingCommand::request(request_code::GET_CONSUMER_STATUS_FROM_CLIENT, opaque);
                forward.put_ext("group", &group);
                forward.put_ext("topic", &topic);
                forward.put_ext("clientId", &client_id);
                forward.put_ext("clientAddr", config.store.consumer_addr(&client_id));
                let Some(response) = forward_to_consumer(
                    config,
                    &group,
                    &client_id,
                    request_code::GET_CONSUMER_STATUS_FROM_CLIENT,
                    opaque,
                    &forward,
                )
                .await?
                else {
                    continue;
                };
                if response.code != response_code::SUCCESS {
                    continue;
                }
                let Ok(value) = serde_json::from_slice::<serde_json::Value>(&response.body) else {
                    continue;
                };
                if let Some(table) = value
                    .get("messageQueueTable")
                    .and_then(|value| value.as_object())
                {
                    consumer_table
                        .insert(client_id.clone(), serde_json::Value::Object(table.clone()));
                    for (queue, offset) in table {
                        merged_table.insert(queue.clone(), offset.clone());
                    }
                }
            }
            let body = serde_json::json!({
                "consumerTable": consumer_table,
                "messageQueueTable": merged_table
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(serde_json::to_vec(&body).unwrap_or_default()),
            ))
        }
        request_code::CONSUME_MESSAGE_DIRECTLY => {
            let group = request_field(ext, &cmd.body, "consumerGroup");
            let client_id = request_field(ext, &cmd.body, "clientId");
            if group.is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark("consumerGroup is required"),
                ))
            } else if config.store.consumer_ids(&group).is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark(format!("the consumer group[{group}] not online")),
                ))
            } else {
                forward_to_consumer(
                    config,
                    &group,
                    &client_id,
                    request_code::CONSUME_MESSAGE_DIRECTLY,
                    opaque,
                    &cmd,
                )
                .await
            }
        }
        request_code::QUERY_TOPIC_CONSUME_BY_WHO => {
            let topic = request_field(ext, &cmd.body, "topic");
            let groups = config.store.groups_subscribed_to(&topic);
            let body = serde_json::json!({ "groupList": groups });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(body.to_string()),
            ))
        }
        request_code::REGISTER_MESSAGE_FILTER_CLASS => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque)
                .with_remark("filter class registered (filtering runs on the consumer)"),
        )),
        request_code::CLONE_GROUP_OFFSET => {
            let source = request_field(ext, &cmd.body, "srcGroup");
            let target = request_field(ext, &cmd.body, "destGroup");
            let topic = request_field(ext, &cmd.body, "topic");
            if source.is_empty() || target.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("srcGroup and destGroup are required"),
                ));
            }
            let mut cloned = 0usize;
            for (offset_topic, queue_id, offset) in config.store.consumer_offsets(&source) {
                if !topic.is_empty() && offset_topic != topic {
                    continue;
                }
                config
                    .store
                    .update_offset(&target, &offset_topic, queue_id, offset);
                cloned += 1;
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark(format!("cloned {cloned} offsets from {source} to {target}")),
            ))
        }
        request_code::WIPE_WRITE_PERM_OF_BROKER => {
            config
                .read_only
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark("write permission wiped; broker is now read-only"),
            ))
        }
        request_code::SUSPEND_CONSUMER => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque)
                .with_remark("consumer suspend accepted (client-side pause)"),
        )),
        request_code::RESUME_CONSUMER => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque)
                .with_remark("consumer resume accepted"),
        )),
        request_code::WHO_CONSUME_THE_MESSAGE => {
            let group = request_field(ext, &cmd.body, "consumerGroup");
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                    bytes::Bytes::from(
                        serde_json::json!({
                            "consumerIdList": config.store.consumer_ids(&group),
                        })
                        .to_string(),
                    ),
                ),
            ))
        }
        request_code::GET_BROKER_CLUSTER_ACL_INFO => {
            let body = config
                .acl_policy
                .as_ref()
                .map(|policy| policy.read().unwrap().describe())
                .unwrap_or_else(|| serde_json::json!({ "accounts": [] }));
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque)
                .with_body(bytes::Bytes::from(body.to_string()));
            // 4.9.8 answers through GetBrokerAclConfigResponseHeader; expose the
            // same fields as ext values so admin tooling can read them.
            resp.put_ext(
                "brokerAddr",
                format!("{}:{}", config.listen.ip(), config.store_port),
            );
            resp.put_ext("brokerName", config.broker_name.clone());
            resp.put_ext("clusterName", config.cluster.clone());
            resp.put_ext("version", "1");
            resp.put_ext("allAclFileVersion", "{}");
            Ok(Some(resp))
        }
        request_code::UPDATE_AND_CREATE_ACL_CONFIG => {
            let access_key = request_field(ext, &cmd.body, "accessKey");
            let secret_key = request_field(ext, &cmd.body, "secretKey");
            let admin = request_field(ext, &cmd.body, "admin") == "true";
            if access_key.is_empty() || secret_key.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("accessKey and secretKey are required"),
                ));
            }
            match &config.acl_policy {
                Some(policy) => {
                    policy
                        .write()
                        .unwrap()
                        .upsert_account(&access_key, &secret_key, admin);
                    save_runtime_acl(config.store.root(), policy);
                    Ok(Some(
                        RemotingCommand::response(response_code::SUCCESS, opaque).with_remark(
                            "account applied at runtime; on-disk acl file is unchanged",
                        ),
                    ))
                }
                None => Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_remark("no acl policy configured; account not applied"),
                )),
            }
        }
        request_code::DELETE_ACL_CONFIG => {
            let access_key = request_field(ext, &cmd.body, "accessKey");
            if access_key.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("accessKey is required"),
                ));
            }
            match &config.acl_policy {
                Some(policy) => {
                    let removed = policy.write().unwrap().remove_account(&access_key);
                    save_runtime_acl(config.store.root(), policy);
                    Ok(Some(
                        RemotingCommand::response(response_code::SUCCESS, opaque)
                            .with_remark(format!("account removed at runtime: {removed}")),
                    ))
                }
                None => Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_remark("no acl policy configured"),
                )),
            }
        }
        request_code::UPDATE_GLOBAL_WHITE_ADDRS_CONFIG => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque)
                .with_remark("global white addresses are applied from the configured acl file"),
        )),
        request_code::PUT_KV_CONFIG => {
            let namespace = request_field(ext, &cmd.body, "namespace");
            let key = request_field(ext, &cmd.body, "key");
            let value = request_field(ext, &cmd.body, "value");
            if namespace.is_empty() || key.is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("namespace and key are required"),
                ))
            } else {
                broker_kv().lock().unwrap().insert((namespace, key), value);
                save_broker_kv(config.store.root());
                Ok(Some(RemotingCommand::response(
                    response_code::SUCCESS,
                    opaque,
                )))
            }
        }
        request_code::GET_KV_CONFIG => {
            let namespace = request_field(ext, &cmd.body, "namespace");
            let key = request_field(ext, &cmd.body, "key");
            match broker_kv()
                .lock()
                .unwrap()
                .get(&(namespace.clone(), key.clone()))
            {
                Some(value) => Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                        bytes::Bytes::from(
                            serde_json::json!({
                                "namespace": namespace,
                                "key": key,
                                "value": value,
                            })
                            .to_string(),
                        ),
                    ),
                )),
                None => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark(format!("no config for {namespace}/{key}")),
                )),
            }
        }
        request_code::DELETE_KV_CONFIG => {
            let namespace = request_field(ext, &cmd.body, "namespace");
            let key = request_field(ext, &cmd.body, "key");
            let removed = broker_kv()
                .lock()
                .unwrap()
                .remove(&(namespace.clone(), key.clone()));
            match removed {
                Some(_) => {
                    save_broker_kv(config.store.root());
                    Ok(Some(RemotingCommand::response(
                        response_code::SUCCESS,
                        opaque,
                    )))
                }
                None => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark(format!("no config for {namespace}/{key}")),
                )),
            }
        }
        request_code::GET_KVLIST_BY_NAMESPACE => {
            let namespace = request_field(ext, &cmd.body, "namespace");
            let mut map = serde_json::Map::new();
            for ((known_namespace, key), value) in broker_kv().lock().unwrap().iter() {
                if *known_namespace == namespace {
                    map.insert(key.clone(), serde_json::json!(value));
                }
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                    bytes::Bytes::from(serde_json::Value::Object(map).to_string()),
                ),
            ))
        }
        request_code::GET_UNIT_TOPIC_LIST
        | request_code::GET_HAS_UNIT_SUB_TOPIC_LIST
        | request_code::GET_HAS_UNIT_SUB_UNUNIT_TOPIC_LIST => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                bytes::Bytes::from(serde_json::json!({ "topicList": [] }).to_string()),
            ),
        )),
        request_code::GET_SYSTEM_TOPIC_LIST_FROM_BROKER => {
            let addr = format!("{}:{}", config.listen.ip(), config.store_port);
            let body = serde_json::json!({
                "brokerAddr": addr,
                "topicList": [
                    "TBW102",
                    "%RETRY%full_link_consumer",
                    "RMQ_SYS_TRACE_TOPIC",
                    "RMQ_SYS_TRANS_HALF_TOPIC",
                    "RMQ_SYS_TRANS_OP_HALF_TOPIC"
                ]
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::UPDATE_BROKER_CONFIG => {
            // 4.9.8 sends the new config as "key=value" lines in the body.
            let text = String::from_utf8_lossy(&cmd.body);
            let mut applied = 0usize;
            for line in text.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((key, value)) = line.split_once('=') {
                    let key = key.trim();
                    if key.is_empty() {
                        continue;
                    }
                    broker_config_overrides()
                        .lock()
                        .unwrap()
                        .insert(key.to_string(), value.trim().to_string());
                    applied += 1;
                }
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_remark(format!(
                    "accepted and applied {applied} runtime config value(s); on-disk config is unchanged"
                )),
            ))
        }
        request_code::GET_ALL_CONSUMER_OFFSET => {
            let mut groups = serde_json::Map::new();
            for group in config.store.offset_groups() {
                let mut table = serde_json::Map::new();
                for (topic, queue_id, offset) in config.store.consumer_offsets(&group) {
                    table.insert(format!("{topic}@{queue_id}"), serde_json::json!(offset));
                }
                groups.insert(group, serde_json::Value::Object(table));
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                    bytes::Bytes::from(serde_json::Value::Object(groups).to_string()),
                ),
            ))
        }
        request_code::CLEAN_EXPIRED_CONSUMEQUEUE => {
            let freed = config.store.trim_commitlogs();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark(format!("released {freed} bytes")),
            ))
        }
        request_code::QUERY_CORRECTION_OFFSET => Ok(Some(
            RemotingCommand::response(response_code::SUCCESS, opaque).with_body(
                bytes::Bytes::from(serde_json::json!({ "offset": 0 }).to_string()),
            ),
        )),
        request_code::GET_BROKER_CONFIG => {
            let mut values = std::collections::BTreeMap::new();
            values.insert("brokerName".to_string(), config.broker_name.clone());
            values.insert("brokerId".to_string(), "0".to_string());
            values.insert("clusterName".to_string(), config.cluster.clone());
            values.insert("brokerIP1".to_string(), config.listen.ip().to_string());
            values.insert("listenPort".to_string(), config.store_port.to_string());
            for (key, value) in broker_config_overrides().lock().unwrap().iter() {
                values.insert(key.clone(), value.clone());
            }
            let body: String = values
                .into_iter()
                .map(|(key, value)| format!("{key}={value}\n"))
                .collect();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body)),
            ))
        }
        request_code::UPDATE_COLD_DATA_FLOW_CTR_CONFIG => {
            let body = serde_json::from_slice(&cmd.body).unwrap_or(serde_json::json!({}));
            let read_bps = body
                .get("readMaxBytesPerSecond")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            mq_store::set_cold_read_bytes_per_second(read_bps);
            *config.cold_data_flow_ctr.write().unwrap() = body;
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::REMOVE_COLD_DATA_FLOW_CTR_CONFIG => {
            mq_store::set_cold_read_bytes_per_second(0);
            *config.cold_data_flow_ctr.write().unwrap() = serde_json::json!({});
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::POP_ROLLBACK => {
            // 5.5.1 transfers POP state from the KV store to the FS store; this
            // broker only has in-memory/FS leases, so the transfer is a no-op.
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "transferred": 0,
                "backend": "fs",
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::PEEK_MESSAGE => {
            let topic = ext
                .and_then(|fields| fields.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            let queue = ext
                .and_then(|fields| fields.get("queueId"))
                .and_then(|value| value.parse::<i32>().ok())
                .unwrap_or(0);
            let offset = ext
                .and_then(|fields| fields.get("queueOffset"))
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);
            let messages = config
                .store
                .read(topic, queue, offset, 1)
                .unwrap_or_default()
                .0;
            match messages.first() {
                Some(message) => {
                    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                    resp.body = serde_json::to_vec(&serde_json::json!({
                        "msgId": message.msg_id,
                        "topic": message.topic,
                        "queueId": message.queue_id,
                        "queueOffset": message.queue_offset,
                        "body": String::from_utf8_lossy(&message.body),
                        "properties": message.properties,
                    }))
                    .unwrap_or_default()
                    .into();
                    Ok(Some(resp))
                }
                None => Ok(Some(
                    RemotingCommand::response(response_code::PULL_NOT_FOUND, opaque)
                        .with_remark("message not found"),
                )),
            }
        }
        request_code::GET_PARENT_TOPIC_INFO => {
            let bind = ext
                .and_then(|fields| {
                    fields
                        .get("bindTopic")
                        .or_else(|| fields.get("parentTopic"))
                })
                .map(String::as_str)
                .unwrap_or_default();
            let lite = ext
                .and_then(|fields| fields.get("liteTopic"))
                .map(String::as_str)
                .unwrap_or_default();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "parentTopic": bind,
                "liteTopic": lite,
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::NOTIFY_UNSUBSCRIBE_LITE => {
            let group = ext
                .and_then(|fields| fields.get("group").or_else(|| fields.get("consumerGroup")))
                .map(String::as_str)
                .unwrap_or_default();
            let bind = ext
                .and_then(|fields| fields.get("bindTopic"))
                .map(String::as_str)
                .unwrap_or_default();
            let lite_topic = ext
                .and_then(|fields| fields.get("liteTopic"))
                .map(String::as_str)
                .unwrap_or_default();
            let client_id = ext
                .and_then(|fields| fields.get("clientId"))
                .map(String::as_str)
                .unwrap_or_default();
            if group.is_empty() || bind.is_empty() || lite_topic.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("group/bindTopic/liteTopic are required"),
                ));
            }
            config.store.sync_lite_subscription_for_client(
                client_id,
                group,
                bind,
                "PARTIAL_REMOVE",
                &[lite_topic.to_string()],
            );
            lite_events().publish(mq_lite::LiteEvent {
                group: group.to_string(),
                topic: bind.to_string(),
                action: "PARTIAL_REMOVE".to_string(),
                lite_topics: vec![lite_topic.to_string()],
            });
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::TRIGGER_LITE_DISPATCH => {
            let group = ext
                .and_then(|fields| fields.get("group").or_else(|| fields.get("consumerGroup")))
                .map(String::as_str)
                .unwrap_or_default();
            let bind = ext
                .and_then(|fields| fields.get("bindTopic"))
                .map(String::as_str)
                .unwrap_or_default();
            let lite_topics = if group.is_empty() || bind.is_empty() {
                Vec::new()
            } else {
                config.store.lite_subscriptions(group, bind)
            };
            lite_events().publish(mq_lite::LiteEvent {
                group: group.to_string(),
                topic: bind.to_string(),
                action: "TRIGGER".to_string(),
                lite_topics: lite_topics.clone(),
            });
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "group": group,
                "bindTopic": bind,
                "liteTopics": lite_topics,
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::CHECK_ROCKSDB_CQ_WRITE_PROGRESS => {
            let enabled = cfg!(feature = "rocksdb")
                && matches!(
                    std::env::var("MQ_ROCKSDB_CQ").as_deref(),
                    Ok("1") | Ok("true")
                );
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "rocksdbCQEnable": enabled,
                "writeProgress": 0,
                "message": if enabled { "rocksdb mirror enabled" } else { "file consume queue backend" },
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::EXPORT_ROCKSDB_CONFIG_TO_JSON => {
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "rocksdbCQEnable": cfg!(feature = "rocksdb")
                    && matches!(std::env::var("MQ_ROCKSDB_CQ").as_deref(), Ok("1") | Ok("true")),
                "rocksdbTimerEnable": false,
                "backend": if cfg!(feature = "rocksdb")
                    && matches!(std::env::var("MQ_ROCKSDB_CQ").as_deref(), Ok("1") | Ok("true")) { "rocksdb-mirror" } else { "file" },
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::GET_COLD_DATA_FLOW_CTR_INFO => {
            let value = config.cold_data_flow_ctr.read().unwrap().clone();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&value).unwrap_or_default().into();
            Ok(Some(resp))
        }
        request_code::SET_COMMITLOG_READ_MODE => {
            let mode = ext
                .and_then(|fields| fields.get("mode"))
                .map(String::as_str)
                .unwrap_or("memory");
            *config.commitlog_read_mode.write().unwrap() = mode.to_string();
            mq_store::set_read_mode_file(mode == "file");
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::CONTROLLER_GET_REPLICA_INFO => {
            let path = config.store.root().join("controller.json");
            let state = crate::controller::ControllerState::load(&path);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "master": state.master,
                "syncStateSet": state.sync_state_set,
                "epoch": state.epoch,
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::CONTROLLER_GET_METADATA_INFO => {
            let path = config.store.root().join("controller.json");
            let state = crate::controller::ControllerState::load(&path);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "brokerName": config.broker_name,
                "cluster": config.cluster,
                "master": state.master,
                "epoch": state.epoch,
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::GET_BROKER_MEMBER_GROUP => {
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "brokerName": config.broker_name,
                "cluster": config.cluster,
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::GET_BROKER_HA_STATUS => {
            let read_only = config.read_only.load(std::sync::atomic::Ordering::Relaxed);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({
                "brokerName": config.broker_name,
                "role": if config.broker_is_slave { "slave" } else { "master" },
                "readOnly": read_only,
                "raft": config.raft.is_some(),
            }))
            .unwrap_or_default()
            .into();
            Ok(Some(resp))
        }
        request_code::AUTH_CREATE_USER | request_code::AUTH_UPDATE_USER => {
            let target = ext
                .and_then(|fields| fields.get("accessKey"))
                .map(String::as_str)
                .unwrap_or_default();
            let secret = ext
                .and_then(|fields| fields.get("secretKey"))
                .map(String::as_str)
                .unwrap_or_default();
            match (&config.acl_policy, target.is_empty() || secret.is_empty()) {
                (Some(policy), false) => {
                    policy
                        .write()
                        .unwrap()
                        .upsert_account(target, secret, false);
                    persist_acl_runtime(config);
                    Ok(Some(RemotingCommand::response(
                        response_code::SUCCESS,
                        opaque,
                    )))
                }
                _ => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("acl policy and accessKey/secretKey are required"),
                )),
            }
        }
        request_code::AUTH_DELETE_USER => {
            let target = ext
                .and_then(|fields| fields.get("accessKey"))
                .map(String::as_str)
                .unwrap_or_default();
            match &config.acl_policy {
                Some(policy) if !target.is_empty() => {
                    let removed = policy.write().unwrap().remove_account(target);
                    persist_acl_runtime(config);
                    Ok(Some(if removed {
                        RemotingCommand::response(response_code::SUCCESS, opaque)
                    } else {
                        RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                            .with_remark("user not found")
                    }))
                }
                _ => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("acl policy and accessKey are required"),
                )),
            }
        }
        request_code::AUTH_CREATE_ACL | request_code::AUTH_UPDATE_ACL => {
            let target = ext
                .and_then(|fields| fields.get("accessKey"))
                .map(String::as_str)
                .unwrap_or_default();
            let topic = ext
                .and_then(|fields| fields.get("topic"))
                .map(String::as_str)
                .unwrap_or("*");
            let group = ext
                .and_then(|fields| fields.get("group"))
                .map(String::as_str)
                .unwrap_or("*");
            let perm = ext
                .and_then(|fields| fields.get("perm"))
                .map(String::as_str)
                .unwrap_or("R");
            match &config.acl_policy {
                Some(policy) if !target.is_empty() => {
                    let updated = policy.write().unwrap().set_permissions(
                        target,
                        vec![crate::acl::AclPermission {
                            topic: topic.to_string(),
                            group: group.to_string(),
                            perm: perm.to_string(),
                        }],
                    );
                    persist_acl_runtime(config);
                    Ok(Some(if updated {
                        RemotingCommand::response(response_code::SUCCESS, opaque)
                    } else {
                        RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                            .with_remark("user not found")
                    }))
                }
                _ => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("acl policy and accessKey are required"),
                )),
            }
        }
        request_code::AUTH_DELETE_ACL => {
            let target = ext
                .and_then(|fields| fields.get("accessKey"))
                .map(String::as_str)
                .unwrap_or_default();
            match &config.acl_policy {
                Some(policy) if !target.is_empty() => {
                    let cleared = policy.write().unwrap().clear_permissions(target);
                    persist_acl_runtime(config);
                    Ok(Some(if cleared {
                        RemotingCommand::response(response_code::SUCCESS, opaque)
                    } else {
                        RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                            .with_remark("user not found")
                    }))
                }
                _ => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("acl policy and accessKey are required"),
                )),
            }
        }
        request_code::AUTH_LIST_USER
        | request_code::AUTH_GET_USER
        | request_code::AUTH_GET_ACL
        | request_code::AUTH_LIST_ACL => {
            let body = config
                .acl_policy
                .as_ref()
                .map(|policy| policy.read().unwrap().describe())
                .unwrap_or_else(|| serde_json::json!({"accounts": []}));
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&body).unwrap_or_default().into();
            Ok(Some(resp))
        }
        request_code::QUERY_TOPICS_BY_CONSUMER => {
            let group = ext
                .and_then(|fields| fields.get("consumerGroup").or_else(|| fields.get("group")))
                .map(String::as_str)
                .unwrap_or_default();
            let topics: Vec<String> = config
                .store
                .subscriptions_for_group(group)
                .into_iter()
                .map(|(topic, _, _)| topic)
                .collect();
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.body = serde_json::to_vec(&serde_json::json!({"topicList": topics}))
                .unwrap_or_default()
                .into();
            Ok(Some(resp))
        }
        request_code::QUERY_SUBSCRIPTION_BY_CONSUMER => {
            let group = ext
                .and_then(|fields| fields.get("consumerGroup").or_else(|| fields.get("group")))
                .map(String::as_str)
                .unwrap_or_default();
            let topic = ext
                .and_then(|fields| fields.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            let subscription = config
                .store
                .subscriptions_for_group(group)
                .into_iter()
                .find(|(subscribed, _, _)| subscribed == topic);
            match subscription {
                Some((topic, sub_string, expression_type)) => {
                    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                    resp.body = serde_json::to_vec(&serde_json::json!({
                        "subscriptionData": {
                            "topic": topic,
                            "subString": sub_string,
                            "classFilterMode": false,
                            "tagsSet": [],
                            "codeSet": [],
                            "subVersion": mq_common::now_ms(),
                            "expressionType": expression_type,
                        }
                    }))
                    .unwrap_or_default()
                    .into();
                    Ok(Some(resp))
                }
                None => Ok(Some(
                    RemotingCommand::response(response_code::SUBSCRIPTION_GROUP_NOT_EXIST, opaque)
                        .with_remark("subscription not found"),
                )),
            }
        }
        request_code::GET_TOPIC_CONFIG => {
            let topic = ext
                .and_then(|fields| fields.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            if topic.is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("topic is required"),
                ))
            } else {
                let (read_queue_nums, write_queue_nums) = config.store.topic_queue_nums(topic);
                let body = serde_json::json!({
                    "topicName": topic,
                    "readQueueNums": read_queue_nums,
                    "writeQueueNums": write_queue_nums,
                    "perm": config.store.topic_perm(topic),
                    "topicSysFlag": 0,
                    "order": false,
                });
                let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                resp.body = serde_json::to_vec(&body).unwrap_or_default().into();
                Ok(Some(resp))
            }
        }
        request_code::GET_SUBSCRIPTIONGROUP_CONFIG => {
            let group = ext
                .and_then(|fields| fields.get("consumerGroup").or_else(|| fields.get("group")))
                .map(String::as_str)
                .unwrap_or_default();
            if group.is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("group is required"),
                ))
            } else {
                let body = serde_json::json!({
                    "groupName": group,
                    "consumeEnable": true,
                    "consumeFromMinEnable": false,
                    "consumeBroadcastEnable": true,
                    "retryQueueNums": 1,
                    "retryMaxTimes": 16,
                    "brokerId": 0,
                    "whichBrokerWhenConsumeSlowly": 1,
                });
                let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
                resp.body = serde_json::to_vec(&body).unwrap_or_default().into();
                Ok(Some(resp))
            }
        }
        request_code::GET_TOPIC_CONFIG_LIST => {
            let requested = ext
                .and_then(|m| m.get("topicList"))
                .map(String::as_str)
                .unwrap_or("")
                .to_string();
            let topics: Vec<String> = if requested.is_empty() {
                Vec::new()
            } else {
                requested
                    .split(',')
                    .map(str::trim)
                    .filter(|topic| !topic.is_empty())
                    .map(str::to_string)
                    .collect()
            };
            let table = topic_config_table(config, Some(&topics));
            let body = serde_json::json!({ "topicConfigTable": table });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::GET_TOPIC_NAME_LIST | request_code::GET_TOPICS_BY_CLUSTER => {
            let body = serde_json::json!({ "topicList": config.store.topic_names() });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::GET_ALL_DELAY_OFFSET => {
            // 4.9.8 ScheduleMessageService.encode(): offset per delay level.
            // Our scheduled messages live in SCHEDULE_TOPIC_XXXX with
            // queueId = level - 1 for the 18 default levels.
            let mut table = serde_json::Map::new();
            let schedule = crate::store::SCHEDULE_TOPIC;
            for level in 1..=18i32 {
                let offset = config.store.max_offset(schedule, level - 1);
                table.insert(level.to_string(), serde_json::json!(offset));
            }
            let body = serde_json::json!({ "offsetTable": table });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::QUERY_CONSUME_TIME_SPAN => {
            let topic = request_field(ext, &cmd.body, "topic");
            let group = request_field(ext, &cmd.body, "group");
            if topic.is_empty() || !config.store.topic_names().iter().any(|t| t == &topic) {
                Ok(Some(
                    RemotingCommand::response(response_code::TOPIC_NOT_EXIST, opaque)
                        .with_remark(format!("topic[{topic}] not exist")),
                ))
            } else {
                let mut spans = Vec::new();
                for queue_id in 0..config.store.topic_queue_nums(&topic).0 {
                    let min_ts = config.store.earliest_store_time(&topic, queue_id);
                    let max_offset = config.store.max_offset(&topic, queue_id);
                    let max_ts = if max_offset > 0 {
                        config
                            .store
                            .read(&topic, queue_id, max_offset - 1, 1)
                            .ok()
                            .and_then(|(messages, _, _)| {
                                messages.first().map(|message| message.store_timestamp)
                            })
                            .unwrap_or(-1)
                    } else {
                        -1
                    };
                    let consumer_offset = config.store.query_offset(&group, &topic, queue_id);
                    let consume_ts = if consumer_offset > 0 {
                        config
                            .store
                            .read(&topic, queue_id, consumer_offset - 1, 1)
                            .ok()
                            .and_then(|(messages, _, _)| {
                                messages.first().map(|message| message.store_timestamp)
                            })
                            .unwrap_or(min_ts)
                    } else {
                        min_ts
                    };
                    let delay_time = if consumer_offset < max_offset {
                        config
                            .store
                            .read(&topic, queue_id, consumer_offset.max(0), 1)
                            .ok()
                            .and_then(|(messages, _, _)| {
                                messages
                                    .first()
                                    .map(|message| mq_common::now_ms() - message.store_timestamp)
                            })
                            .unwrap_or(0)
                    } else {
                        0
                    };
                    spans.push(serde_json::json!({
                        "messageQueue": {
                            "topic": topic,
                            "brokerName": config.broker_name,
                            "queueId": queue_id,
                        },
                        "minTimeStamp": min_ts,
                        "maxTimeStamp": max_ts,
                        "consumeTimeStamp": consume_ts,
                        "delayTime": delay_time,
                    }));
                }
                let body = serde_json::json!({ "consumeTimeSpanSet": spans });
                Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_body(bytes::Bytes::from(body.to_string())),
                ))
            }
        }
        request_code::QUERY_CONSUME_QUEUE => {
            let topic = request_field(ext, &cmd.body, "topic");
            let queue_id: i32 = request_field(ext, &cmd.body, "queueId")
                .parse()
                .unwrap_or(-1);
            let index: i64 = request_field(ext, &cmd.body, "index").parse().unwrap_or(0);
            let count: i64 = request_field(ext, &cmd.body, "count")
                .parse()
                .unwrap_or(32)
                .clamp(1, 256);
            let (read_queue_nums, write_queue_nums) = config.store.topic_queue_nums(&topic);
            if topic.is_empty()
                || queue_id < 0
                || queue_id >= read_queue_nums.max(write_queue_nums).max(1)
                || !config.store.topic_names().iter().any(|t| t == &topic)
            {
                Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark(format!("{queue_id}@{topic} is not exist!")),
                ))
            } else {
                let min_index = config.store.min_offset(&topic, queue_id);
                let max_index = config.store.max_offset(&topic, queue_id);
                let queue_data: Vec<serde_json::Value> = config
                    .store
                    .read(&topic, queue_id, index, count as usize)
                    .map(|(messages, _, _)| {
                        messages
                            .into_iter()
                            .map(|message| {
                                serde_json::json!({
                                    "physicOffset": message.physical_offset,
                                    "physicSize": message.body.len(),
                                    "tagsCode": 0,
                                    "eval": true,
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let body = serde_json::json!({
                    "subscriptionData": serde_json::Value::Null,
                    "filterData": serde_json::Value::Null,
                    "queueData": queue_data,
                    "maxQueueIndex": max_index,
                    "minQueueIndex": min_index,
                });
                Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_body(bytes::Bytes::from(body.to_string())),
                ))
            }
        }
        request_code::VIEW_BROKER_STATS_DATA => {
            let stats_name = request_field(ext, &cmd.body, "statsName");
            let stats_key = request_field(ext, &cmd.body, "statsKey");
            if stats_name != "SEND_NUMS" && stats_name != "CONSUME_NUMS" {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark(format!("The stats <{stats_name}> <{stats_key}> not exist")),
                ));
            }
            let window_secs = STATS_WINDOW.as_secs_f64();
            let produce_root =
                PRODUCED_WINDOW.get_or_init(|| parking_lot::RwLock::new(HashMap::new()));
            let (count, total_ms) = if stats_name == "SEND_NUMS" {
                let topics = if stats_key.is_empty() {
                    config.store.topic_names()
                } else {
                    vec![stats_key.clone()]
                };
                topics.iter().fold((0u64, 0u64), |acc, topic| {
                    let (count, ms) = window_totals(produce_root, topic);
                    (acc.0 + count, acc.1 + ms)
                })
            } else {
                let consume_root =
                    CONSUMED_WINDOW.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
                let mut map = consume_root.lock().unwrap();
                let now = std::time::Instant::now();
                let mut totals = (0u64, 0u64);
                for ((_group, known), queue) in map.iter_mut() {
                    if !stats_key.is_empty() && known != &stats_key {
                        continue;
                    }
                    while queue
                        .front()
                        .is_some_and(|(at, _)| now.duration_since(*at) > STATS_WINDOW)
                    {
                        queue.pop_front();
                    }
                    for (_, latency) in queue.iter() {
                        totals = (totals.0 + 1, totals.1 + latency);
                    }
                }
                totals
            };
            let sum = count as i64;
            let tps = count as f64 / window_secs;
            let avgpt = if count == 0 {
                0.0
            } else {
                total_ms as f64 / count as f64
            };
            let item = serde_json::json!({
                "sum": sum,
                "tps": tps,
                "avgpt": avgpt,
            });
            let body = serde_json::json!({
                "statsMinute": item.clone(),
                "statsHour": item.clone(),
                "statsDay": item,
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::GET_CONSUMER_RUNNING_INFO => {
            // 4.9.8 forwards this request to the consumer and relays its reply.
            // mq-rust does not proxy client-side running info, so answer
            // CONSUMER_NOT_ONLINE when the client is absent and a clear
            // SYSTEM_ERROR when it is online (degraded, see docs/34).
            let group = request_field(ext, &cmd.body, "consumerGroup");
            let client_id = request_field(ext, &cmd.body, "clientId");
            if group.is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark("consumerGroup is required"),
                ))
            } else if config.store.consumer_ids(&group).is_empty() {
                Ok(Some(
                    RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                        .with_remark(format!("the consumer group[{group}] not online")),
                ))
            } else {
                let forward_opaque =
                    CLIENT_REQUEST_OPAQUE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let (tx, rx) = tokio::sync::oneshot::channel();
                pending_client_requests()
                    .lock()
                    .unwrap()
                    .insert(forward_opaque, tx);
                let mut forward = RemotingCommand::request(
                    request_code::GET_CONSUMER_RUNNING_INFO,
                    forward_opaque,
                );
                forward.ext_fields = cmd.ext_fields.clone();
                forward.body = cmd.body.clone();
                let delivered = if client_id.is_empty() {
                    config.consumers.send(&group, forward.clone())
                } else {
                    config
                        .consumers
                        .send_to(&group, &client_id, forward.clone())
                        || config.consumers.send(&group, forward.clone())
                };
                if !delivered {
                    pending_client_requests()
                        .lock()
                        .unwrap()
                        .remove(&forward_opaque);
                    return Ok(Some(
                        RemotingCommand::response(response_code::CONSUMER_NOT_ONLINE, opaque)
                            .with_remark(format!("the consumer group[{group}] not online")),
                    ));
                }
                match tokio::time::timeout(std::time::Duration::from_secs(5), rx).await {
                    Ok(Ok(mut response)) => {
                        response.opaque = opaque;
                        Ok(Some(response))
                    }
                    _ => {
                        pending_client_requests()
                            .lock()
                            .unwrap()
                            .remove(&forward_opaque);
                        Ok(Some(
                            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                                .with_remark(format!(
                                    "client {client_id} did not answer GET_CONSUMER_RUNNING_INFO"
                                )),
                        ))
                    }
                }
            }
        }
        request_code::GET_BROKER_CONSUME_STATS => {
            // 4.9.8 ConsumeStatsList: one map per group, each holding that
            // group's ConsumeStats (one per topic) with a MessageQueue-keyed
            // offset table. Jackson writes POJO map keys through toString(),
            // so keys mirror MessageQueue.toString().
            let mut stats_list = Vec::new();
            let mut total_diff = 0i64;
            let mut groups = config.store.subscription_groups();
            groups.extend(config.store.offset_groups());
            groups.sort();
            groups.dedup();
            for group in groups {
                let mut by_topic: std::collections::BTreeMap<
                    String,
                    serde_json::Map<String, serde_json::Value>,
                > = std::collections::BTreeMap::new();
                for (topic, queue_id, consumer_offset) in config.store.consumer_offsets(&group) {
                    let broker_offset = config.store.max_offset(&topic, queue_id);
                    total_diff += (broker_offset - consumer_offset).max(0);
                    let last_timestamp = if consumer_offset > 0 {
                        config
                            .store
                            .read(&topic, queue_id, consumer_offset - 1, 1)
                            .ok()
                            .and_then(|(messages, _, _)| {
                                messages.first().map(|message| message.store_timestamp)
                            })
                            .unwrap_or(0)
                    } else {
                        0
                    };
                    let key = format!(
                        "MessageQueue [topic={topic}, brokerName={}, queueId={queue_id}]",
                        config.broker_name
                    );
                    by_topic.entry(topic).or_default().insert(
                        key,
                        serde_json::json!({
                            "brokerOffset": broker_offset,
                            "consumerOffset": consumer_offset,
                            "lastTimestamp": last_timestamp,
                        }),
                    );
                }
                let consume_stats: Vec<serde_json::Value> = by_topic
                    .into_iter()
                    .map(|(topic, offset_table)| {
                        serde_json::json!({
                            "offsetTable": offset_table,
                            "consumeTps": window_consumed(&group, topic.as_str()).0 as f64
                                / STATS_WINDOW.as_secs_f64(),
                            "topic": topic,
                        })
                    })
                    .collect();
                let mut group_map = serde_json::Map::new();
                group_map.insert(group.clone(), serde_json::Value::Array(consume_stats));
                stats_list.push(serde_json::Value::Object(group_map));
            }
            let body = serde_json::json!({
                "brokerAddr": format!("{}:{}", config.listen.ip(), config.store_port),
                "consumeStatsList": stats_list,
                "totalDiff": total_diff,
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        316 => {
            // 4.9.8 CLEAN_UNUSED_TOPIC: drop topics that hold no messages.
            let mut removed = Vec::new();
            for topic in config.store.topic_names() {
                if topic.starts_with("RMQ_SYS_")
                    || topic.starts_with("%RETRY%")
                    || topic == "TBW102"
                    || topic == crate::store::SCHEDULE_TOPIC
                {
                    continue;
                }
                let empty = (0..config.store.topic_queue_nums(&topic).0.max(0)).all(|queue| {
                    config.store.max_offset(&topic, queue) <= config.store.min_offset(&topic, queue)
                });
                if empty {
                    config.store.delete_topic(&topic);
                    removed.push(topic);
                }
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark(format!("removed {} unused topic(s)", removed.len())),
            ))
        }
        request_code::DELETE_EXPIRED_COMMITLOG => {
            // Retention already drops messages/queues; deleting segments that
            // are fully below every queue's earliest retained message is the
            // 4.9.8 DELETE_EXPIRED_COMMITLOG equivalent.
            let freed = config.store.trim_commitlogs();
            tracing::info!(freed, "expired commitlog trimmed");
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark(format!("released {freed} bytes")),
            ))
        }
        request_code::RESUME_CHECK_HALF_MESSAGE => {
            let msg_id = request_field(ext, &cmd.body, "msgId");
            if msg_id.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("msgId is required"),
                ));
            }
            if config.store.resume_half(&msg_id) {
                Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_remark(format!("half message {msg_id} scheduled for re-check")),
                ))
            } else {
                Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque).with_remark(
                        format!("half message {msg_id} not found or already settled"),
                    ),
                ))
            }
        }
        request_code::TRIGGER_DELETE_FILES => {
            // 4.9.8 TRIGGER_DELETE_FILES: run the retention/cleanup pass now.
            let freed = config.store.trim_commitlogs();
            tracing::info!(freed, "delete files triggered");
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_remark(format!("triggered file cleanup, released {freed} bytes")),
            ))
        }
        request_code::GET_ALL_PRODUCER_INFO => {
            let mut groups: std::collections::BTreeMap<String, Vec<serde_json::Value>> =
                std::collections::BTreeMap::new();
            for (group, client_id, addr, last_seen) in config.store.producer_table() {
                groups.entry(group).or_default().push(serde_json::json!({
                    "clientId": client_id,
                    "remoteIP": addr,
                    "language": "JAVA",
                    "version": 0,
                    "lastUpdateTimestamp": last_seen,
                }));
            }
            let body = serde_json::json!({ "data": groups });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::GET_BROKER_CLUSTER_INFO => {
            let addr = format!("{}:{}", config.listen.ip(), config.store_port);
            let mut table = serde_json::Map::new();
            table.insert(
                config.broker_name.clone(),
                serde_json::json!({
                    "brokerName": config.broker_name,
                    "brokerAddrs": { "0": addr }
                }),
            );
            let mut clusters = serde_json::Map::new();
            clusters.insert(
                config.cluster.clone(),
                serde_json::json!([config.broker_name]),
            );
            let body = serde_json::json!({
                "brokerAddrTable": table,
                "clusterAddrTable": clusters
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        request_code::GET_BROKER_RUNTIME_INFO => {
            // Real counters where cheap: total stored messages, the earliest
            // stored timestamp and the current put TPS window.
            let mut total_put = 0i64;
            let mut earliest = i64::MAX;
            for topic in config.store.topic_names() {
                for queue_id in 0..config.store.topic_queue_nums(&topic).0 {
                    total_put += config.store.max_offset(&topic, queue_id)
                        - config.store.min_offset(&topic, queue_id);
                    let first = config.store.earliest_store_time(&topic, queue_id);
                    if first > 0 {
                        earliest = earliest.min(first);
                    }
                }
            }
            let earliest = if earliest == i64::MAX {
                mq_common::now_ms()
            } else {
                earliest
            };
            let produce_root =
                PRODUCED_WINDOW.get_or_init(|| parking_lot::RwLock::new(HashMap::new()));
            let window_count: u64 = config
                .store
                .topic_names()
                .iter()
                .map(|topic| window_totals(produce_root, topic).0)
                .sum();
            let tps = format!(
                "{:.2} {:.2} {:.2}",
                window_count as f64 / STATS_WINDOW.as_secs_f64(),
                window_count as f64 / STATS_WINDOW.as_secs_f64(),
                window_count as f64 / STATS_WINDOW.as_secs_f64()
            );
            let total_get: u64 = {
                let nums = GET_NUMS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
                let guard = nums.lock().unwrap();
                guard.values().copied().sum()
            };
            let consumed_window: u64 = {
                let root = CONSUMED_WINDOW.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
                let mut map = root.lock().unwrap();
                let now = std::time::Instant::now();
                let mut count = 0u64;
                for queue in map.values_mut() {
                    while queue
                        .front()
                        .is_some_and(|(at, _)| now.duration_since(*at) > STATS_WINDOW)
                    {
                        queue.pop_front();
                    }
                    count += queue.len() as u64;
                }
                count
            };
            let get_tps = format!(
                "{:.2} {:.2} {:.2}",
                consumed_window as f64 / STATS_WINDOW.as_secs_f64(),
                consumed_window as f64 / STATS_WINDOW.as_secs_f64(),
                consumed_window as f64 / STATS_WINDOW.as_secs_f64()
            );
            let body = serde_json::json!({
                "table": {
                    "msgPutTotalYesterdayMorning": "0",
                    "msgPutTotalTodayMorning": "0",
                    "msgPutTotalTodayNow": total_put.to_string(),
                    "msgGetTotalYesterdayMorning": "0",
                    "msgGetTotalTodayMorning": "0",
                    "msgGetTotalTodayNow": total_get.to_string(),
                    "putTps": tps,
                    "getTransferedTps": get_tps,
                    "sendThreadPoolQueueSize": "0",
                    "pullThreadPoolQueueSize": "0",
                    "sendThreadPoolQueueHeadWaitTimeMills": "0",
                    "pullThreadPoolQueueHeadWaitTimeMills": "0",
                    "pageCacheLockTimeMills": "0",
                    "earliestMessageTimeStamp": earliest.to_string(),
                    "commitLogDiskRatio": format!(
                    "{:.4}",
                    disk_used_ratio(config.store.root()).unwrap_or(0.0)
                ),
                "commitLogDirCapacity": match disk_space(config.store.root()) {
                    Some((total, free)) => format!(
                        "Total : {}, Free : {}.",
                        human_bytes(total),
                        human_bytes(free)
                    ),
                    None => "Total : 0.0B, Free : 0.0B.".to_string(),
                },
                    "brokerVersionDesc": "MQ_RUST_R2",
                    "brokerVersion": "MQ_RUST_R2"
                }
            })
            .to_string();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body)),
            ))
        }
        request_code::QUERY_BROKER_OFFSET => {
            // 4.9.8 QUERY_BROKER_OFFSET returns the queue's max offset (the
            // same value as GET_MAX_OFFSET).
            let req = GetMaxOffsetRequest::from_ext(ext)?;
            let offset = config.store.max_offset(&req.topic, req.queue_id);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.put_ext("offset", offset.to_string());
            Ok(Some(resp))
        }
        request_code::GET_MAX_OFFSET => {
            let req = GetMaxOffsetRequest::from_ext(ext)?;
            let offset = config.store.max_offset(&req.topic, req.queue_id);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.put_ext("offset", offset.to_string());
            Ok(Some(resp))
        }
        request_code::GET_MIN_OFFSET => {
            let req = GetMaxOffsetRequest::from_ext(ext)?;
            let offset = config.store.min_offset(&req.topic, req.queue_id);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.put_ext("offset", offset.to_string());
            Ok(Some(resp))
        }
        // RocketMQ routes 29/32 to AdminBrokerProcessor; the request/response
        // headers are the same flat extFields map.
        request_code::SEARCH_OFFSET_BY_TIMESTAMP => {
            let req = SearchOffsetRequest::from_ext(ext)?;
            let offset = config
                .store
                .offset_by_timestamp(&req.topic, req.queue_id, req.timestamp);
            tracing::debug!(
                topic = %req.topic,
                queue = req.queue_id,
                timestamp = req.timestamp,
                offset,
                "search offset by timestamp"
            );
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            SearchOffsetResponse { offset }.apply(&mut resp);
            Ok(Some(resp))
        }
        request_code::GET_EARLIEST_MSG_STORETIME => {
            let req = EarliestStoreTimeRequest::from_ext(ext)?;
            let timestamp = config.store.earliest_store_time(&req.topic, req.queue_id);
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            EarliestStoreTimeResponse { timestamp }.apply(&mut resp);
            Ok(Some(resp))
        }
        request_code::VIEW_MESSAGE_BY_ID => {
            let req = ViewMessageRequest::from_ext(ext)?;
            match config.store.find_by_physical(req.offset) {
                Some(msg) => Ok(Some(
                    RemotingCommand::response(response_code::SUCCESS, opaque)
                        .with_body(bytes::Bytes::from(msg.encode())),
                )),
                None => Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque).with_remark(
                        format!("can not find message by the offset, {}", req.offset),
                    ),
                )),
            }
        }
        request_code::GET_CONSUMER_LIST_BY_GROUP => {
            let group = get(ext, "consumerGroup")?;
            let ids = config.store.consumer_ids(group);
            if ids.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark(format!("no consumer for this group, {group}")),
                ));
            }
            let body = serde_json::json!({ "consumerIdList": ids }).to_string();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body)),
            ))
        }
        request_code::LOCK_BATCH_MQ => {
            let body: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::Value::Null);
            let client_id = body
                .get("clientId")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            let mq_set: Vec<serde_json::Value> = body
                .get("mqSet")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default();
            let now = mq_common::now_ms();
            let ttl = rebalance_lock_ttl_ms();
            let mut locks = config.rebalance_locks.lock().unwrap();
            // Expire stale locks first, so a dead consumer cannot hold a queue.
            locks.retain(|_, (_, expire_at)| *expire_at > now);
            let mut locked = Vec::new();
            for mq in &mq_set {
                let topic = mq
                    .get("topic")
                    .and_then(|value| value.as_str())
                    .unwrap_or("")
                    .to_string();
                let queue_id = mq.get("queueId").and_then(|value| value.as_i64());
                let Some(queue_id) = queue_id else { continue };
                let key = (topic.clone(), queue_id as i32);
                let available = locks
                    .get(&key)
                    .map(|(holder, _)| holder == &client_id)
                    .unwrap_or(true);
                if available {
                    locks.insert(key, (client_id.clone(), now + ttl));
                    locked.push(serde_json::json!({
                        "topic": topic,
                        "brokerName": config.broker_name,
                        "queueId": queue_id,
                    }));
                }
            }
            drop(locks);
            let response = serde_json::json!({ "lockOKMQSet": locked }).to_string();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(response)),
            ))
        }
        request_code::UNLOCK_BATCH_MQ => {
            let body: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::Value::Null);
            let client_id = body
                .get("clientId")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            let mq_set = body
                .get("mqSet")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default();
            let mut locks = config.rebalance_locks.lock().unwrap();
            for mq in &mq_set {
                let topic = mq
                    .get("topic")
                    .and_then(|value| value.as_str())
                    .unwrap_or("");
                let queue_id = mq.get("queueId").and_then(|value| value.as_i64());
                if let Some(queue_id) = queue_id {
                    let key = (topic.to_string(), queue_id as i32);
                    if locks
                        .get(&key)
                        .map(|(holder, _)| holder == &client_id)
                        .unwrap_or(false)
                    {
                        locks.remove(&key);
                    }
                }
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::CHECK_CLIENT_CONFIG => {
            // 4.9.8 expects the string "true" when the client config is current.
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.version = 409;
            resp.body = bytes::Bytes::from_static(b"true");
            Ok(Some(resp))
        }
        request_code::GET_CONSUME_STATS => {
            let group = get(ext, "consumerGroup")?;
            let topic_filter = ext.and_then(|m| m.get("topic")).map(String::as_str);
            let mut table = serde_json::Map::new();
            for (topic, queue_id, consumer_offset, broker_offset) in
                config.store.consumer_progress(group)
            {
                if let Some(filter) = topic_filter {
                    if !filter.is_empty() && filter != topic {
                        continue;
                    }
                }
                let mq = serde_json::json!({
                    "topic": topic,
                    "brokerName": config.broker_name,
                    "queueId": queue_id,
                })
                .to_string();
                table.insert(
                    mq,
                    serde_json::json!({
                        "brokerOffset": broker_offset,
                        "consumerOffset": consumer_offset,
                        "lastTimestamp": mq_common::now_ms(),
                    }),
                );
            }
            let body = serde_json::json!({
                "offsetTable": table,
                "consumeTps": 0.0,
            })
            .to_string();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(body),
            ))
        }
        400 => {
            // QUERY_ASSIGNMENT (5.x POP/assignment): return every queue of the
            // topic to the asking client, with the request mode.
            let payload: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::json!({}));
            let field = |name: &str| {
                payload[name]
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| ext.and_then(|m| m.get(name).cloned()))
                    .unwrap_or_default()
            };
            let topic = field("topic");
            let group = field("consumerGroup");
            let mode_entry = message_request_modes()
                .lock()
                .expect("request mode lock")
                .get(&(topic.clone(), group.clone()))
                .cloned();
            let requested_mode = mode_entry
                .as_ref()
                .and_then(|entry| entry.get("mode").and_then(|value| value.as_str()))
                .map(str::to_string);
            let pop_share = mode_entry
                .as_ref()
                .and_then(|entry| entry.get("popShareQueueNum"))
                .and_then(|value| value.as_i64())
                .unwrap_or(-1);
            // 5.5.1: retry topics are always PULL; otherwise use the persisted
            // SET_MESSAGE_REQUEST_MODE value, falling back to the broker
            // default PULL.
            let mode = if topic.starts_with("%RETRY%") {
                "PULL".to_string()
            } else {
                requested_mode.unwrap_or_else(|| "PULL".to_string())
            };
            let mut queue_ids: Vec<i64> = config
                .store
                .static_mapping(&topic)
                .and_then(|mapping| {
                    mapping
                        .get("hostedQueues")
                        .and_then(|queues| queues.as_object())
                        .map(|queues| {
                            queues
                                .keys()
                                .filter_map(|key| key.parse::<i64>().ok())
                                .collect()
                        })
                })
                .filter(|ids: &Vec<i64>| !ids.is_empty())
                .unwrap_or_else(|| {
                    (0..config.store.topic_queue_nums(&topic).0.max(0) as i64).collect()
                });
            queue_ids.sort_unstable();
            let message_model = field("messageModel");
            let client_id = field("clientId");
            let strategy = field("strategyName");
            let assigned_ids: Vec<i64> = if message_model == "BROADCASTING" {
                queue_ids.clone()
            } else if message_model == "CLUSTERING" && !group.is_empty() && !client_id.is_empty() {
                // 5.5.1 QueryAssignmentProcessor CLUSTERING load balancing:
                // AVG / AVG_BY_CIRCLE with cidAll sorted.
                let mut cids = config.store.consumer_ids(&group);
                if !cids.contains(&client_id) {
                    cids.push(client_id.clone());
                }
                cids.sort();
                cids.dedup();
                if let Some(index) = cids.iter().position(|cid| cid == &client_id) {
                    let count = cids.len();
                    if mode == "POP" {
                        if pop_share <= 0 || pop_share >= count as i64 - 1 {
                            // 5.5.1 allocate4Pop: queueId=-1 per queue collapses
                            // to one POP assignment per broker in the Set.
                            vec![-1]
                        } else if count <= queue_ids.len() {
                            // Share this client's AVG/ByCircle queues with the
                            // next pop_share clients in sorted cid order.
                            let mut ids =
                                allocate_queue_share(&queue_ids, count, index, &strategy);
                            for offset in 1..=pop_share as usize {
                                let next = (index + offset) % count;
                                ids.extend(allocate_queue_share(
                                    &queue_ids,
                                    count,
                                    next,
                                    &strategy,
                                ));
                            }
                            ids
                        } else if queue_ids.is_empty() {
                            Vec::new()
                        } else {
                            // 5.5.1 allocate() fallback: one queue per client.
                            vec![queue_ids[index % queue_ids.len()]]
                        }
                    } else {
                        allocate_queue_share(&queue_ids, count, index, &strategy)
                    }
                } else {
                    Vec::new()
                }
            } else if mode == "POP" {
                vec![-1]
            } else {
                queue_ids.clone()
            };
            let assignments: Vec<serde_json::Value> = assigned_ids
                .into_iter()
                .map(|queue_id| {
                    serde_json::json!({
                        "messageQueue": {
                            "topic": topic,
                            "brokerName": config.broker_name,
                            "queueId": queue_id,
                        },
                        "mode": mode,
                    })
                })
                .collect();
            let body = serde_json::json!({
                "messageQueueAssignments": assignments,
            })
            .to_string();
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(body),
            ))
        }
        18 | 225 | 5002 | 5003 => {
            // Batch 5.x admin requests.
            let payload: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::json!({}));
            let mut changed = false;
            match cmd.code {
                18 => {
                    if let Some(list) = payload["topicConfigList"].as_array() {
                        for item in list {
                            let topic = item["topicName"]
                                .as_str()
                                .or_else(|| item["topic"].as_str())
                                .unwrap_or_default();
                            if !topic.is_empty() {
                                let (default_read, default_write) =
                                    config.store.topic_queue_nums(topic);
                                let read_queue_nums = item["readQueueNums"]
                                    .as_i64()
                                    .map(|v| v as i32)
                                    .unwrap_or(default_read);
                                let write_queue_nums = item["writeQueueNums"]
                                    .as_i64()
                                    .map(|v| v as i32)
                                    .unwrap_or(default_write);
                                config.store.set_topic_queue_nums(
                                    topic,
                                    read_queue_nums,
                                    write_queue_nums,
                                );
                                config.store.create_topic(topic);
                                let perm = item["perm"].as_u64().unwrap_or(6) as u8;
                                config.store.set_topic_perm(topic, perm);
                                changed = true;
                            }
                        }
                    }
                }
                5002 => {
                    if let Some(list) = payload["topicList"].as_array() {
                        for item in list {
                            if let Some(topic) = item.as_str() {
                                if !topic.is_empty() {
                                    config.store.delete_topic(topic);
                                    changed = true;
                                }
                            }
                        }
                    }
                }
                225 => {
                    if let Some(list) = payload["groupConfigList"].as_array() {
                        for item in list {
                            if let Some(group) = item["groupName"].as_str() {
                                if !group.is_empty() {
                                    config.store.create_subscription_group(group);
                                    let mut attributes = std::collections::HashMap::new();
                                    if let Some(map) = item.get("attributes").and_then(|v| v.as_object())
                                    {
                                        for (key, value) in map {
                                            let text = match value {
                                                serde_json::Value::String(text) => Some(text.clone()),
                                                serde_json::Value::Bool(flag) => Some(flag.to_string()),
                                                serde_json::Value::Number(number) => {
                                                    Some(number.to_string())
                                                }
                                                _ => None,
                                            };
                                            if let Some(text) = text {
                                                attributes.insert(key.clone(), text);
                                            }
                                        }
                                    }
                                    if let Some(flag) = item.get("consumeEnable").and_then(|v| v.as_bool())
                                    {
                                        attributes.insert("consume.enable".into(), flag.to_string());
                                    }
                                    if let Some(topic) =
                                        item.get("liteBindTopic").and_then(|v| v.as_str())
                                    {
                                        attributes.insert("lite.bind.topic".into(), topic.to_string());
                                    }
                                    if let Some(flag) =
                                        item.get("consumeMessageOrderly").and_then(|v| v.as_bool())
                                    {
                                        attributes
                                            .insert("consume.message.orderly".into(), flag.to_string());
                                    }
                                    if !attributes.is_empty() {
                                        config.store.set_group_attributes(group, attributes);
                                    }
                                    changed = true;
                                }
                            }
                        }
                    }
                }
                5003 => {
                    if let Some(list) = payload["groupNameList"].as_array() {
                        for item in list {
                            if let Some(group) = item.as_str() {
                                if !group.is_empty() {
                                    config.store.delete_subscription_group(group);
                                    changed = true;
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            if changed {
                config.register_kick.notify_one();
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        353 => {
            let payload: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::json!({}));
            let field = |name: &str| {
                payload[name]
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| ext.and_then(|m| m.get(name).cloned()))
                    .unwrap_or_default()
            };
            let group = field("group");
            let topic = field("topic");
            let readable = payload["readable"].as_bool().or_else(|| {
                ext.and_then(|m| m.get("readable"))
                    .map(|v| v == "true" || v == "1")
            });
            if let Some(readable) = readable {
                if !group.is_empty() && !topic.is_empty() {
                    config.store.set_group_forbidden(&group, &topic, !readable);
                }
            }
            let body = serde_json::json!({
                "group": group,
                "topic": topic,
                "readable": !config.store.group_forbidden(&group, &topic),
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(serde_json::to_vec(&body).unwrap_or_default()),
            ))
        }
        215 => {
            let topic = ext
                .and_then(|m| m.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            if !topic.is_empty() {
                config.store.delete_topic(topic);
                config.register_kick.notify_one();
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        17 => {
            let topic = ext
                .and_then(|m| m.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            let perm = ext
                .and_then(|m| m.get("perm"))
                .and_then(|value| value.parse::<u8>().ok())
                .or_else(|| {
                    serde_json::from_slice::<serde_json::Value>(&cmd.body)
                        .ok()
                        .and_then(|v| v.get("perm").and_then(|p| p.as_u64()))
                        .map(|p| p as u8)
                })
                .unwrap_or(6);
            let attributes = ext
                .and_then(|m| m.get("attributes"))
                .cloned()
                .or_else(|| {
                    serde_json::from_slice::<serde_json::Value>(&cmd.body)
                        .ok()
                        .and_then(|v| v.get("attributes").cloned())
                        .and_then(|attributes| match attributes {
                            serde_json::Value::String(text) => Some(text),
                            serde_json::Value::Object(object) => Some(
                                object
                                    .iter()
                                    .filter_map(|(key, value)| {
                                        value.as_str().map(|value| format!("{key}={value}"))
                                    })
                                    .collect::<Vec<_>>()
                                    .join(","),
                            ),
                            _ => None,
                        })
                })
                .unwrap_or_default();
            let queue_payload = serde_json::from_slice::<serde_json::Value>(&cmd.body).ok();
            let read_queue_nums = ext
                .and_then(|m| m.get("readQueueNums"))
                .and_then(|value| value.parse::<i32>().ok())
                .or_else(|| {
                    queue_payload
                        .as_ref()
                        .and_then(|v| v.get("readQueueNums"))
                        .and_then(|v| v.as_i64())
                        .map(|v| v as i32)
                })
                .unwrap_or_else(|| config.store.topic_queue_nums(topic).0);
            let write_queue_nums = ext
                .and_then(|m| m.get("writeQueueNums"))
                .and_then(|value| value.parse::<i32>().ok())
                .or_else(|| {
                    queue_payload
                        .as_ref()
                        .and_then(|v| v.get("writeQueueNums"))
                        .and_then(|v| v.as_i64())
                        .map(|v| v as i32)
                })
                .unwrap_or_else(|| config.store.topic_queue_nums(topic).1);
            if !topic.is_empty() {
                let existed = config.store.topic_exists(topic);
                config
                    .store
                    .set_topic_queue_nums(topic, read_queue_nums, write_queue_nums);
                config.store.create_topic(topic);
                config.store.set_topic_perm(topic, perm);
                if let Some(message_type) = parse_topic_message_type_attribute(&attributes) {
                    config.store.set_topic_message_type(topic, &message_type);
                } else if !existed {
                    // 5.5.1 TopicConfig default message.type is NORMAL; leaves
                    // explicitly typed existing topics untouched on updates.
                    config.store.set_topic_message_type(topic, "NORMAL");
                }
                config.register_kick.notify_one();
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        513 => {
            // UPDATE_AND_CREATE_STATIC_TOPIC: create the topic and persist the
            // `hostedQueues` mapping (TopicQueueMappingDetail body).
            let payload: serde_json::Value =
                serde_json::from_slice(&cmd.body).unwrap_or(serde_json::json!({}));
            let topic = ext
                .and_then(|m| m.get("topic"))
                .map(String::as_str)
                .or_else(|| payload["topic"].as_str())
                .unwrap_or_default();
            let perm = ext
                .and_then(|m| m.get("perm"))
                .and_then(|value| value.parse::<u8>().ok())
                .or_else(|| payload["perm"].as_u64().map(|p| p as u8))
                .unwrap_or(6);
            if !topic.is_empty() {
                config.store.create_topic(topic);
                config.store.set_topic_perm(topic, perm);
                if payload.get("hostedQueues").is_some() {
                    config.store.set_static_mapping(topic, payload.clone());
                }
                config.register_kick.notify_one();
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        21 => {
            let table = topic_config_table(config, None);
            let body = serde_json::json!({ "topicConfigTable": table });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(bytes::Bytes::from(body.to_string())),
            ))
        }
        200 => {
            let group = ext
                .and_then(|m| m.get("groupName"))
                .or_else(|| ext.and_then(|m| m.get("subscriptionGroup")))
                .map(String::as_str)
                .map(str::to_string)
                .or_else(|| {
                    serde_json::from_slice::<serde_json::Value>(&cmd.body)
                        .ok()
                        .and_then(|v| {
                            v.get("groupName")
                                .and_then(|g| g.as_str())
                                .map(str::to_string)
                        })
                })
                .unwrap_or_default();
            if !group.is_empty() {
                config.store.create_subscription_group(&group);
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        207 => {
            let group = ext
                .and_then(|m| m.get("groupName"))
                .map(String::as_str)
                .map(str::to_string)
                .or_else(|| {
                    serde_json::from_slice::<serde_json::Value>(&cmd.body)
                        .ok()
                        .and_then(|v| {
                            v.get("groupName")
                                .and_then(|g| g.as_str())
                                .map(str::to_string)
                        })
                })
                .unwrap_or_default();
            if !group.is_empty() {
                config.store.delete_subscription_group(&group);
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        201 => {
            let mut table = serde_json::Map::new();
            for group in config.store.subscription_groups() {
                let attributes = config.store.group_attributes(&group);
                let consume_enable = attributes
                    .get("consume.enable")
                    .map(|value| value != "false")
                    .unwrap_or(true);
                table.insert(
                    group.clone(),
                    serde_json::json!({
                        "groupName": group,
                        "consumeEnable": consume_enable,
                        "consumeFromMinEnable": false,
                        "consumeBroadcastEnable": true,
                        "retryMaxTimes": 16,
                        "retryQueueNums": 1,
                        "brokerId": 0,
                        "whichBrokerWhenConsumeSlowly": 1,
                        "attributes": attributes,
                        "consumeMessageOrderly": config
                            .store
                            .group_consume_orderly(&group),
                    }),
                );
            }
            let body = serde_json::json!({ "subscriptionGroupTable": table });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(serde_json::to_vec(&body).unwrap_or_default()),
            ))
        }
        212 => {
            // 4.9.8 RESET_CONSUMER_OFFSET_IN_BROKER: reset by timestamp for the
            // given topic/group (all queues), without involving the client.
            let group = ext
                .and_then(|m| m.get("groupName"))
                .or_else(|| ext.and_then(|m| m.get("consumerGroup")))
                .map(String::as_str)
                .unwrap_or("")
                .to_string();
            let topic = ext
                .and_then(|m| m.get("topic"))
                .map(String::as_str)
                .unwrap_or("")
                .to_string();
            let timestamp = ext
                .and_then(|m| m.get("timestamp"))
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);
            if group.is_empty() || topic.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("groupName and topic are required"),
                ));
            }
            let mut last = 0i64;
            for queue in 0..config.store.topic_queue_nums(&topic).0 {
                let offset = if timestamp > 0 {
                    config.store.offset_by_timestamp(&topic, queue, timestamp)
                } else {
                    0
                };
                last = offset;
                config.store.update_offset(&group, &topic, queue, offset);
            }
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_remark(format!(
                    "reset {group}/{topic} to timestamp {timestamp} (queue0 offset {last})"
                )),
            ))
        }
        327 => {
            // 4.9.8 ADD_WRITE_PERM_OF_BROKER: add WRITE to an existing topic.
            let topic = ext
                .and_then(|m| m.get("topic"))
                .map(String::as_str)
                .unwrap_or_default();
            let mut added = 0;
            if !topic.is_empty() {
                let perm = config.store.topic_perm(topic);
                if perm & 2 == 0 {
                    config.store.set_topic_perm(topic, perm | 2);
                    added = 1;
                }
            }
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            resp.put_ext("addTopicCount", added.to_string());
            Ok(Some(resp))
        }
        211 => {
            // 4.9.8 RESET_CONSUMER_OFFSET_IN_CONSUMER: proxy the reset to the
            // consumer client (the client owns the rebalance/offset logic).
            let group = request_field(ext, &cmd.body, "consumerGroup");
            let client_id = request_field(ext, &cmd.body, "clientId");
            if group.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("consumerGroup is required"),
                ));
            }
            forward_to_consumer(
                config,
                &group,
                &client_id,
                request_code::RESET_CONSUMER_OFFSET_IN_CONSUMER,
                opaque,
                &cmd,
            )
            .await
        }
        324 | 325 => {
            // SEND_REPLY_MESSAGE / SEND_REPLY_MESSAGE_V2: push the reply to the
            // producer that asked for it (PUSH_REPLY_MESSAGE_TO_CLIENT 326).
            // 4.9.8 also waits for the client's response and can store the reply
            // when storeReplyMessageEnable is on; here the push is
            // fire-and-forget and storing is left to the caller's reply topic.
            // 324 uses the V1 header (`properties`); 325 is the V2 header where
            // fields are single letters, so decode through SendMessageRequest.
            let properties = if cmd.code == 325 {
                SendMessageFields::from_ext(ext, true)
                    .map(|req| req.properties)
                    .unwrap_or_default()
            } else {
                request_field(ext, &cmd.body, "properties")
            };
            // Properties are `KEY\u{1}VALUE` pairs joined by `\u{2}`
            // (mq_protocol::message::PROPERTY_SEPARATOR).
            let sender_id = properties
                .split(mq_protocol::message::PROPERTY_SEPARATOR)
                .find_map(|entry| entry.strip_prefix(concat!("REPLY_TO_CLIENT", "\u{1}")))
                .map(str::to_string)
                .or_else(|| request_field(ext, &cmd.body, "REPLY_TO_CLIENT").into());
            let sender_id = match sender_id {
                Some(id) if !id.is_empty() => id,
                _ => {
                    return Ok(Some(
                        RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                            .with_remark("reply message properties[REPLY_TO_CLIENT] is missing"),
                    ));
                }
            };
            // 326 is decoded by the client with the V1 ReplyMessageRequestHeader,
            // so rebuild the fields instead of forwarding the V2 request header.
            let v2 = cmd.code == 325;
            let head = |v1: &str, v2_key: &str| -> String {
                if v2 {
                    ext.and_then(|m| m.get(v2_key)).cloned().unwrap_or_default()
                } else {
                    request_field(ext, &cmd.body, v1)
                }
            };
            let reply_topic = head("topic", "b");
            let reply_queue = head("queueId", "d");
            let reply_sys_flag = head("sysFlag", "e");
            let push_opaque =
                CLIENT_REQUEST_OPAQUE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (tx, rx) = tokio::sync::oneshot::channel();
            pending_client_requests()
                .lock()
                .unwrap()
                .insert(push_opaque, tx);
            let now = mq_common::now_ms();
            let mut push = RemotingCommand::request(326, push_opaque);
            push.put_ext("topic", &reply_topic);
            push.put_ext(
                "queueId",
                if reply_queue.is_empty() {
                    "0".to_string()
                } else {
                    reply_queue.clone()
                },
            );
            push.put_ext(
                "sysFlag",
                if reply_sys_flag.is_empty() {
                    "0".to_string()
                } else {
                    reply_sys_flag.clone()
                },
            );
            push.put_ext("flag", "0");
            push.put_ext("properties", &properties);
            push.put_ext("bornTimestamp", now.to_string());
            push.put_ext("storeTimestamp", now.to_string());
            push.put_ext("bornHost", "127.0.0.1:0");
            push.put_ext("storeHost", "127.0.0.1:0");
            push.body = cmd.body.clone();
            if !config.producers.send_to_client(&sender_id, push) {
                pending_client_requests()
                    .lock()
                    .unwrap()
                    .remove(&push_opaque);
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque).with_remark(
                        format!("push reply message fail, channel of <{sender_id}> not found"),
                    ),
                ));
            }
            // 4.9.8 waits for the client's PUSH_REPLY_MESSAGE_TO_CLIENT response
            // before answering the producer.
            match tokio::time::timeout(std::time::Duration::from_secs(5), rx).await {
                Ok(Ok(response)) => {
                    if response.code == response_code::SUCCESS {
                        // 4.9.8 storeReplyMessageEnable (default false): keep a
                        // copy of the reply in its topic when enabled.
                        if config.store_reply_message {
                            let topic = reply_topic.clone();
                            if !topic.is_empty() {
                                let now = mq_common::now_ms();
                                let reply = mq_protocol::message::StoredMessage {
                                    msg_id: mq_protocol::message::new_msg_id(),
                                    topic,
                                    queue_id: 0,
                                    queue_offset: 0,
                                    physical_offset: 0,
                                    sys_flag: 0,
                                    flag: request_field(ext, &cmd.body, "flag")
                                        .parse()
                                        .unwrap_or(0),
                                    born_timestamp: now,
                                    born_host: [127, 0, 0, 1],
                                    born_port: 0,
                                    store_timestamp: now,
                                    store_host: [127, 0, 0, 1],
                                    store_port: config.store_port,
                                    reconsume_times: 0,
                                    prepared_transaction_offset: -1,
                                    body: cmd.body.clone(),
                                    properties,
                                };
                                if let Err(err) = config.store.append(reply) {
                                    tracing::warn!(error = %err, "store reply message failed");
                                }
                            }
                        }
                        Ok(Some(
                            RemotingCommand::response(response_code::SUCCESS, opaque)
                                .with_remark("reply message pushed to client"),
                        ))
                    } else {
                        Ok(Some(
                            RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                                .with_remark(format!(
                                    "push reply message to {sender_id} fail, response code={} remark={:?}",
                                    response.code, response.remark
                                )),
                        ))
                    }
                }
                _ => {
                    pending_client_requests()
                        .lock()
                        .unwrap()
                        .remove(&push_opaque);
                    Ok(Some(
                        RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                            .with_remark(format!("push reply message to {sender_id} timeout")),
                    ))
                }
            }
        }
        213 => {
            // 4.9.8 ADJUST_CONSUMER_THREAD_POOL: broker proxies the request to
            // the consumer client and returns its response.
            let group = request_field(ext, &cmd.body, "consumerGroup");
            let client_id = request_field(ext, &cmd.body, "clientId");
            if group.is_empty() {
                return Ok(Some(
                    RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("consumerGroup is required"),
                ));
            }
            forward_to_consumer(
                config,
                &group,
                &client_id,
                request_code::ADJUST_CONSUMER_THREAD_POOL,
                opaque,
                &cmd,
            )
            .await
        }
        202 => {
            // 4.9.8 TopicStatsTable: `offsetTable` keyed by the fastjson form of
            // MessageQueue (an unquoted object key) with per-queue min/max
            // offsets. Built as text because serde_json cannot emit that key form.
            let broker = serde_json::to_string(&config.broker_name).unwrap_or_default();
            let mut entries = Vec::new();
            for topic in config.store.topic_names() {
                let topic_json = serde_json::to_string(&topic).unwrap_or_default();
                for queue_id in 0..config.store.topic_queue_nums(&topic).0 {
                    let min = config.store.min_offset(&topic, queue_id);
                    let max = config.store.max_offset(&topic, queue_id);
                    entries.push(format!(
                        "{{\"brokerName\":{broker},\"queueId\":{queue_id},\"topic\":{topic_json}}}:{{\"lastUpdateTimestamp\":{},\"maxOffset\":{max},\"minOffset\":{min}}}",
                        mq_common::now_ms()
                    ));
                }
            }
            let body = format!("{{\"offsetTable\":{{{}}}}}", entries.join(","));
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque).with_body(body),
            ))
        }
        203 => {
            let group = ext
                .and_then(|m| m.get("consumerGroup"))
                .map(String::as_str)
                .unwrap_or_default();
            let mut connection_set = Vec::new();
            let mut subscription_table = serde_json::Map::new();
            for (topic, sub_string, expression_type) in config.store.subscriptions_for_group(group)
            {
                subscription_table.insert(
                    topic.clone(),
                    serde_json::json!({
                        "topic": topic,
                        "subString": sub_string,
                        "tagsSet": [],
                        "codeSet": [],
                        "subVersion": mq_common::now_ms(),
                        "expressionType": expression_type,
                        "classFilterMode": false
                    }),
                );
            }
            for client_id in config.store.consumer_clients(group) {
                let addr = config.store.consumer_addr(&client_id);
                connection_set.push(serde_json::json!({
                    "clientId": client_id,
                    "clientAddr": addr,
                    "language": "JAVA",
                    "version": 409
                }));
            }
            let body = serde_json::json!({
                "connectionSet": connection_set,
                "subscriptionTable": subscription_table,
                "consumeType": 1,
                "messageModel": 1,
                "consumeFromWhere": 0
            });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(serde_json::to_vec(&body).unwrap_or_default()),
            ))
        }
        204 => {
            // 4.9.8 GET_PRODUCER_CONNECTION_LIST: producers registered by HEART_BEAT
            // for the requested producer group.
            let group = ext
                .and_then(|m| m.get("producerGroup"))
                .map(String::as_str)
                .unwrap_or_default();
            let mut connection_set = Vec::new();
            for client_id in config.store.producer_clients(group) {
                let addr = config.store.producer_addr(&client_id);
                connection_set.push(serde_json::json!({
                    "clientId": client_id,
                    "clientAddr": addr,
                    "language": "JAVA",
                    "version": 409
                }));
            }
            let body = serde_json::json!({ "connectionSet": connection_set });
            Ok(Some(
                RemotingCommand::response(response_code::SUCCESS, opaque)
                    .with_body(serde_json::to_vec(&body).unwrap_or_default()),
            ))
        }
        request_code::HEART_BEAT => {
            if let Ok(body) = serde_json::from_slice::<serde_json::Value>(&cmd.body) {
                if let Some(client_id) = body.get("clientID").and_then(|v| v.as_str()) {
                    if let Some(consumers) = body.get("consumerDataSet").and_then(|v| v.as_array())
                    {
                        for consumer in consumers {
                            if let Some(group) = consumer.get("groupName").and_then(|v| v.as_str())
                            {
                                config.store.register_consumer_addr(
                                    group,
                                    client_id,
                                    &peer.to_string(),
                                );
                                config.store.register_consumer_meta(
                                    client_id,
                                    &cmd.language,
                                    &cmd.version.to_string(),
                                );
                                // 4.9.8 creates %RETRY%<group> on heartbeat so the
                                // consumer can pull its retry queue immediately.
                                let retry_topic = format!("%RETRY%{group}");
                                if !config.store.topic_exists(&retry_topic) {
                                    config.store.create_topic(&retry_topic);
                                }
                                let is_new =
                                    config.consumers.register(group, client_id, sender.clone());
                                if is_new {
                                    let mut notify = RemotingCommand::request(
                                        request_code::NOTIFY_CONSUMER_IDS_CHANGED,
                                        0,
                                    );
                                    notify.put_ext("consumerGroup", group);
                                    for other in config.consumers.others(group, client_id) {
                                        let _ = other.send(notify.clone());
                                    }
                                    tracing::info!(group, client_id, "consumer ids changed");
                                }
                                if let Some(model) =
                                    consumer.get("messageModel").and_then(|v| v.as_str())
                                {
                                    config.store.register_consumer_model(group, model);
                                }
                                if let Some(subs) = consumer
                                    .get("subscriptionDataSet")
                                    .and_then(|v| v.as_array())
                                {
                                    let mut entries = Vec::new();
                                    for sub in subs {
                                        let topic = sub
                                            .get("topic")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or_default();
                                        let sub_string = sub
                                            .get("subString")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or_default();
                                        let expr_type = sub
                                            .get("expressionType")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or("TAG");
                                        if !topic.is_empty() {
                                            entries.push((
                                                topic.to_string(),
                                                sub_string.to_string(),
                                                expr_type.to_string(),
                                            ));
                                        }
                                    }
                                    config.store.set_client_subscriptions(
                                        client_id, group, &entries,
                                    );
                                }
                                tracing::info!(group, client_id, "consumer registered");
                            }
                        }
                    }
                    if let Some(producers) = body.get("producerDataSet").and_then(|v| v.as_array())
                    {
                        for producer in producers {
                            if let Some(group) = producer.get("groupName").and_then(|v| v.as_str())
                            {
                                config.producers.register(group, sender.clone());
                                config.producers.register_client(client_id, sender.clone());
                                config
                                    .store
                                    .register_producer(group, client_id, &peer.to_string());
                                tracing::info!(group, client_id, "producer registered");
                            }
                        }
                    }
                }
            }
            let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
            // Advertise RocketMQ 4.9.8 (ordinal 409); clients gate SQL92
            // filtering on broker version >= V4_1_0.
            resp.version = 409;
            Ok(Some(resp))
        }
        request_code::UNREGISTER_CLIENT => {
            if let Some(client_id) = ext.and_then(|m| m.get("clientID")) {
                config.producers.remove_client(client_id);
            }
            let client_id = if let Some(id) = ext.and_then(|m| m.get("clientID")) {
                Some(id.to_string())
            } else {
                serde_json::from_slice::<serde_json::Value>(&cmd.body)
                    .ok()
                    .and_then(|v| {
                        v.get("clientID")
                            .and_then(|x| x.as_str())
                            .map(str::to_string)
                    })
            };
            if let Some(client_id) = client_id.as_deref() {
                config.store.unregister_client(client_id);
                config.store.remove_client_subscriptions(client_id);
                release_client_locks(config, client_id);
                for group in config.consumers.remove_client(client_id) {
                    let mut notify =
                        RemotingCommand::request(request_code::NOTIFY_CONSUMER_IDS_CHANGED, 0);
                    notify.put_ext("consumerGroup", &group);
                    for other in config.consumers.others(&group, client_id) {
                        let _ = other.send(notify.clone());
                    }
                    tracing::info!(group, client_id, "consumer ids changed (unregister)");
                }
                tracing::info!(client_id, "client unregistered");
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::END_TRANSACTION => {
            let tx_id = ext
                .and_then(|m| m.get("transactionId"))
                .map(String::as_str)
                .unwrap_or_default();
            let msg_id = ext
                .and_then(|m| m.get("msgId"))
                .map(String::as_str)
                .unwrap_or_default();
            let action = ext
                .and_then(|m| m.get("commitOrRollback"))
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(0);
            match action {
                8 => {
                    let raft_committed = if let Some(raft) = &config.raft {
                        let command = mq_raft::MessageCommand {
                            topic: String::new(),
                            queue_id: 0,
                            msg_id: msg_id.to_string(),
                            body: Vec::new(),
                            properties: String::new(),
                            deliver_at_ms: None,
                            tx_id: Some(tx_id.to_string()),
                            tx_kind: Some("commit".into()),
                        };
                        raft.write(command).await.map_err(MqError::Store)?;
                        true
                    } else {
                        false
                    };
                    let committed = if raft_committed {
                        config
                            .store
                            .message_by_id(if msg_id.is_empty() { tx_id } else { msg_id })
                    } else {
                        config.store.commit_half(tx_id, msg_id)?
                    };
                    tracing::info!(
                        tx_id,
                        msg_id,
                        committed = committed.is_some(),
                        "transaction commit"
                    );
                    if committed.is_some() {
                        if let Some(ref committed) = committed {
                            config.trace.record(
                                "tx_commit",
                                &committed.topic,
                                committed.queue_id,
                                committed.queue_offset,
                                &committed.msg_id,
                                None,
                            );
                        }
                        config
                            .metrics
                            .tx_commit_total
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        config
                            .metrics
                            .tx_pending
                            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        config.audit.write(
                            "tx.commit",
                            serde_json::json!({
                                "tx_id": tx_id,
                                "msg_id": msg_id,
                                "operator": "broker",
                            }),
                        );
                        if let Some(tc) = &config.tc {
                            tc.enqueue(TcOp::Commit, tx_id);
                        }
                    }
                }
                12 => {
                    let raft_rollback = if let Some(raft) = &config.raft {
                        let command = mq_raft::MessageCommand {
                            topic: String::new(),
                            queue_id: 0,
                            msg_id: msg_id.to_string(),
                            body: Vec::new(),
                            properties: String::new(),
                            deliver_at_ms: None,
                            tx_id: Some(tx_id.to_string()),
                            tx_kind: Some("rollback".into()),
                        };
                        raft.write(command).await.map_err(MqError::Store)?;
                        true
                    } else {
                        false
                    };
                    let rolled_back = if raft_rollback {
                        true
                    } else {
                        config.store.rollback_half(tx_id, msg_id)
                    };
                    tracing::info!(tx_id, msg_id, rolled_back, "transaction rollback");
                    if rolled_back {
                        config.trace.record("tx_rollback", "", 0, 0, tx_id, None);
                        config
                            .metrics
                            .tx_rollback_total
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        config
                            .metrics
                            .tx_pending
                            .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        config.audit.write(
                            "tx.rollback",
                            serde_json::json!({
                                "tx_id": tx_id,
                                "msg_id": msg_id,
                                "operator": "broker",
                            }),
                        );
                        if let Some(tc) = &config.tc {
                            tc.enqueue(TcOp::Rollback, tx_id);
                        }
                    }
                }
                _ => {
                    tracing::info!(tx_id, msg_id, action, "transaction still unknown");
                }
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        request_code::CONSUMER_SEND_MSG_BACK => {
            tracing::info!(?ext, "send-back request");
            let group = get(ext, "group")?;
            let origin_msg_id = ext
                .and_then(|m| m.get("originMsgId"))
                .map(String::as_str)
                .unwrap_or_default();
            let max: i32 = ext
                .and_then(|m| m.get("maxReconsumeTimes"))
                .and_then(|v| v.parse().ok())
                .unwrap_or(16);
            tracing::info!(group, origin_msg_id, max, "send-back parsed");
            let origin = config.store.find_by_msg_id(origin_msg_id).or_else(|| {
                parse_offset_msg_id(origin_msg_id)
                    .and_then(|offset| config.store.find_by_physical(offset))
            });
            if let Some(origin) = origin {
                let next_retry = config
                    .store
                    .next_retry_times(origin_msg_id, origin.reconsume_times);
                tracing::info!(
                    group,
                    origin_msg_id,
                    current = origin.reconsume_times,
                    next_retry,
                    max,
                    "send-back origin found"
                );
                let is_dlq = next_retry > max;
                let topic = if is_dlq {
                    format!("%DLQ%{group}")
                } else {
                    format!("%RETRY%{group}")
                };
                let mut retry = origin;
                retry.msg_id = new_msg_id();
                retry.topic = topic.clone();
                retry.queue_id = 0;
                retry.queue_offset = 0;
                retry.physical_offset = 0;
                retry.reconsume_times = next_retry;
                retry.store_timestamp = mq_common::now_ms();
                retry.store_host = [127, 0, 0, 1];
                retry.store_port = config.store_port;
                let (queue_offset, delay_ms) = if is_dlq {
                    let saved = config.store.append(retry)?;
                    config.delivery_notify.notify_waiters();
                    (Some(saved.queue_offset), 0)
                } else {
                    // 4.9.8 delays retries through delayLevel = 3 + reconsumeTimes.
                    let delay_ms = retry_delay_ms(next_retry);
                    let at = mq_common::now_ms() + delay_ms;
                    config.store.schedule_delay(retry, at);
                    (None, delay_ms)
                };
                tracing::info!(
                    group,
                    origin_msg_id,
                    retry_topic = %topic,
                    reconsume_times = next_retry,
                    ?queue_offset,
                    delay_ms,
                    dlq = is_dlq,
                    "message sent back"
                );
            } else {
                tracing::warn!(group, origin_msg_id, "send-back origin not found");
            }
            Ok(Some(RemotingCommand::response(
                response_code::SUCCESS,
                opaque,
            )))
        }
        _ => Ok(Some(
            RemotingCommand::response(response_code::REQUEST_CODE_NOT_SUPPORTED, opaque)
                .with_remark(format!("unsupported request code {}", cmd.code)),
        )),
    }
}

fn tag_matches(properties: &str, subscription: Option<&str>) -> bool {
    let Some(sub) = subscription else {
        return true;
    };
    let sub = sub.trim();
    if sub.is_empty() || sub == "*" {
        return true;
    }
    let tags = properties.split('\u{2}').find_map(|kv| {
        let mut it = kv.splitn(2, '\u{1}');
        if it.next() == Some("TAGS") {
            it.next()
        } else {
            None
        }
    });
    let Some(tags) = tags else {
        return false;
    };
    sub.split("||")
        .any(|pat| tags.split("||").any(|tag| tag.trim() == pat.trim()))
}

fn delay_level_ms(level: i32) -> Option<i64> {
    let ms = match level {
        1 => 1_000,
        2 => 5_000,
        3 => 10_000,
        4 => 30_000,
        5 => 60_000,
        6 => 120_000,
        7 => 180_000,
        8 => 240_000,
        9 => 300_000,
        10 => 360_000,
        11 => 420_000,
        12 => 480_000,
        13 => 540_000,
        14 => 600_000,
        15 => 1_200_000,
        16 => 1_800_000,
        17 => 3_600_000,
        18 => 7_200_000,
        _ => return None,
    };
    Some(ms)
}

fn offset_msg_id(port: u16, offset: u64) -> String {
    // 4-byte IPv4 + 4-byte port + 8-byte commitLog offset, hex encoded.
    format!("7F000001{:08X}{:016X}", port, offset)
}

/// Decode the commitLog offset from a 4.9.8-style msgId so a consumer's
/// `CONSUMER_SEND_MSG_BACK` (which carries the offset-based id, not `UNIQ_KEY`)
/// can still find the stored message.
fn parse_offset_msg_id(msg_id: &str) -> Option<i64> {
    if msg_id.len() != 32 || !msg_id.starts_with("7F000001") {
        return None;
    }
    let offset = u64::from_str_radix(&msg_id[16..], 16).ok()?;
    Some(offset as i64)
}

fn get<'a>(
    ext: Option<&'a std::collections::BTreeMap<String, String>>,
    key: &str,
) -> MqResult<&'a str> {
    ext.and_then(|m| m.get(key))
        .map(String::as_str)
        .ok_or_else(|| MqError::Protocol(format!("missing ext field {key}")))
}

fn acl_signature_valid(
    secret: &str,
    ext: Option<&std::collections::BTreeMap<String, String>>,
    body: &[u8],
    signature: &str,
) -> bool {
    let mut values = String::new();
    if let Some(fields) = ext {
        let mut sorted: Vec<_> = fields.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (name, value) in sorted {
            if name != "Signature" {
                values.push_str(value);
            }
        }
    }
    crate::hmac::rocketmq_signature(secret, &values, body).as_bytes() == signature.as_bytes()
}

/// `MQ_SEND_WAIT_APPLIED=0` disables waiting for the applied message. Read once:
/// the send path checks it for every Raft write, so a per-message env lookup is
/// wasted work.
/// `MQ_SEND_WAIT_APPLIED=0` 关闭等待 apply。只读取一次：Raft 发送热路径每条消息都会
/// 检查该开关，逐条读取环境变量是浪费。
fn wait_applied_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("MQ_SEND_WAIT_APPLIED").as_deref() != Ok("0"))
}

/// Wait for a Raft-applied message: a bounded number of short waits woken by the
/// store notification.
/// 等待 Raft apply 的消息：有界次数的短等待，由 store 通知唤醒。
async fn wait_applied(store: &BrokerStore, msg_id: &str) -> Option<StoredMessage> {
    // Raft applies the entry asynchronously after client_write returns, and the
    // store notifies waiters once a message is registered. Wait on that
    // notification with a short timeout as a safety net; do not poll on a fixed
    // sleep, which put a multi-millisecond floor on every clustered send.
    // Raft 在 client_write 返回后异步 apply，store 在消息注册时通知等待者。这里等待
    // 通知并以短超时兜底；不能用固定 sleep 轮询，否则每次集群发送都有数毫秒下限。
    const MAX_POLLS: usize = 200;
    const POLL_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(20);
    for _ in 0..MAX_POLLS {
        // Register the notification before looking for the message: the Raft
        // apply thread may append between the check and the await, and
        // notify_waiters drops notifications that have no waiter yet.
        let notified = store.notified();
        if let Some(msg) = store.message_by_id(msg_id) {
            return Some(msg);
        }
        let _ = tokio::time::timeout(POLL_TIMEOUT, notified).await;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::reconcile_once;
    use super::AuditLog;
    use super::BrokerStore;
    use super::StoredMessage;
    use super::{delay_level_ms, tag_matches};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn binary_response_is_not_downgraded_to_json_request() {
        let mut resp = mq_protocol::RemotingCommand::response(
            mq_protocol::response_code::SUCCESS,
            7,
        );
        assert_eq!(resp.serialize_type, 1);
        super::keep_response_encoding(&mut resp, 0);
        assert_eq!(resp.serialize_type, 1);

        let mut legacy_json = mq_protocol::RemotingCommand::request(0, 1);
        legacy_json.serialize_type = 0;
        super::keep_response_encoding(&mut legacy_json, 1);
        assert_eq!(legacy_json.serialize_type, 1);
    }

    #[test]
    fn tag_filter_matches_expression() {
        let props = "TAGS\u{1}TagA\u{2}KEYS\u{1}k\u{2}";
        assert!(tag_matches(props, Some("*")));
        assert!(tag_matches(props, Some("TagA")));
        assert!(tag_matches(props, Some("TagB || TagA")));
        assert!(!tag_matches(props, Some("TagB")));
        assert!(!tag_matches("KEYS\u{1}k\u{2}", Some("TagA")));
        assert!(tag_matches("KEYS\u{1}k\u{2}", Some("*")));
    }

    #[test]
    fn pull_response_carries_offset_fields() {
        // A 4.9.8 client resets its offset from nextBeginOffset and uses
        // minOffset/maxOffset for PULL_OFFSET_MOVED decisions.
        let cmd = super::pull_response(
            mq_protocol::response_code::PULL_OFFSET_MOVED,
            9,
            100,
            100,
            250,
            0,
        );
        assert_eq!(cmd.code, mq_protocol::response_code::PULL_OFFSET_MOVED);
        assert_eq!(cmd.ext("nextBeginOffset"), Some("100"));
        assert_eq!(cmd.ext("minOffset"), Some("100"));
        assert_eq!(cmd.ext("maxOffset"), Some("250"));
        assert_eq!(cmd.ext("suggestWhichBrokerId"), Some("0"));

        let not_found = super::pull_response(
            mq_protocol::response_code::PULL_NOT_FOUND,
            9,
            250,
            100,
            250,
            0,
        );
        assert_eq!(not_found.code, mq_protocol::response_code::PULL_NOT_FOUND);
        assert_eq!(not_found.ext("nextBeginOffset"), Some("250"));
    }

    #[test]
    fn pull_result_code_matches_upstream() {
        // FOUND / NO_MATCHED_MESSAGE / NO_MESSAGE_IN_QUEUE.
        assert_eq!(
            super::pull_result_code(3, 2),
            mq_protocol::response_code::SUCCESS
        );
        assert_eq!(
            super::pull_result_code(3, 0),
            mq_protocol::response_code::PULL_RETRY_IMMEDIATELY
        );
        assert_eq!(
            super::pull_result_code(0, 0),
            mq_protocol::response_code::PULL_NOT_FOUND
        );
    }

    #[test]
    fn long_poll_wait_is_bounded() {
        // Push consumers normally ask for 15s; tests and misconfigured clients
        // must not pin a broker task longer than the configured ceiling.
        assert_eq!(super::poll_wait_ms(15_000, 15_000), 15_000);
        assert_eq!(super::poll_wait_ms(30_000, 15_000), 15_000);
        assert_eq!(super::poll_wait_ms(0, 15_000), 1);
        assert_eq!(super::poll_wait_ms(-5, 15_000), 1);
        assert_eq!(super::poll_wait_ms(500, 1_000), 500);
    }

    #[test]
    fn flush_timeout_only_applies_to_sync_mode() {
        // ASYNC flush never reports a disk timeout (RocketMQ returns SUCCESS
        // and lets the scheduler flush).
        assert!(!super::flush_timeout_exceeded(false, 10_000, 5_000));
        assert!(!super::flush_timeout_exceeded(true, 4_999, 5_000));
        assert!(super::flush_timeout_exceeded(true, 5_001, 5_000));
        // A zero threshold disables the check.
        assert!(!super::flush_timeout_exceeded(true, 10_000, 0));
    }

    #[test]
    fn delay_levels_are_rocketmq_compatible() {
        assert_eq!(delay_level_ms(0), None);
        assert_eq!(delay_level_ms(1), Some(1_000));
        assert_eq!(delay_level_ms(2), Some(5_000));
        assert_eq!(delay_level_ms(5), Some(60_000));
        assert_eq!(delay_level_ms(18), Some(7_200_000));
        assert_eq!(delay_level_ms(19), None);
    }

    #[tokio::test]
    async fn reconcile_commits_tc_decided_half() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-reconcile-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
        let audit = AuditLog::open(dir.join("audit.log")).unwrap();
        let msg = StoredMessage {
            msg_id: "TX-RECONCILE".into(),
            topic: "reconcile-topic".into(),
            queue_id: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: 1,
            born_host: [127, 0, 0, 1],
            born_port: 0,
            store_timestamp: 1,
            store_host: [127, 0, 0, 1],
            store_port: 10921,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: bytes::Bytes::from_static(b"tx"),
            properties: String::new(),
        };
        store.prepare_half(msg).unwrap();
        assert_eq!(store.pending_half().len(), 1);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let body = r#"{"status":"committed"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        });
        let tc = crate::tc::TcClient::new(&format!("http://{addr}"));
        let applied = reconcile_once(&store, &tc, &audit).await;
        assert_eq!(applied, 1);
        assert!(store.pending_half().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
#[cfg(test)]
mod reply_cluster_tests {
    use super::*;

    #[test]
    fn reply_requests_get_the_cluster_property() {
        let mut msg = mq_protocol::message::StoredMessage {
            msg_id: "id".into(),
            topic: "t".into(),
            queue_id: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: 0,
            born_host: [127, 0, 0, 1],
            born_port: 0,
            store_timestamp: 0,
            store_host: [127, 0, 0, 1],
            store_port: 0,
            reconsume_times: 0,
            prepared_transaction_offset: -1,
            body: bytes::Bytes::new(),
            properties: "REPLY_TO_CLIENT\u{1}cid".into(),
        };
        add_reply_cluster_property(&mut msg, "DefaultCluster");
        assert_eq!(
            mq_protocol::message::property_value(&msg.properties, "CLUSTER").as_deref(),
            Some("DefaultCluster")
        );
        assert_eq!(
            mq_protocol::message::property_value(&msg.properties, "REPLY_TO_CLIENT").as_deref(),
            Some("cid")
        );
        // Idempotent: a second call must not append another CLUSTER pair.
        add_reply_cluster_property(&mut msg, "Other");
        assert_eq!(
            mq_protocol::message::property_value(&msg.properties, "CLUSTER").as_deref(),
            Some("DefaultCluster")
        );
    }
}
