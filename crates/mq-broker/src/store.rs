//! In-memory topic/queue store for the R1 compatibility milestone.
//!
//! The production store is `mq-store` (CommitLog + ConsumeQueue). R1 keeps the
//! protocol surface honest first: Java SDK -> broker -> pull -> Java SDK. The
//! `StoredMessage` shape is already the one the CommitLog will persist.

use bytes::Bytes;
use mq_common::{MqError, Result};
use mq_protocol::message::StoredMessage;
use mq_store::{CommitLog, ConsumeQueue, CqEntry, IndexFile};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub struct MessageMeta {
    pub msg_id: String,
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub physical_offset: i64,
}

impl From<StoredMessage> for MessageMeta {
    fn from(message: StoredMessage) -> Self {
        Self {
            msg_id: message.msg_id,
            topic: message.topic,
            queue_id: message.queue_id,
            queue_offset: message.queue_offset,
            physical_offset: message.physical_offset,
        }
    }
}
use std::cell::Cell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};

thread_local! {
    /// Set while `open_lazy` runs on this thread; the open path then skips the
    /// commitlog replay and seeds queue lengths from ConsumeQueue files.
    static LAZY_STARTUP: Cell<bool> = const { Cell::new(false) };
}

struct LazyGuard;
impl Drop for LazyGuard {
    fn drop(&mut self) {
        LAZY_STARTUP.with(|flag| flag.set(false));
    }
}

fn lazy_requested() -> bool {
    LAZY_STARTUP.with(|flag| flag.get())
}
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
pub struct QueueState {
    pub messages: Vec<StoredMessage>,
    pub base_offset: i64,
    /// Logical message count. In lazy startup mode `messages` stays empty and
    /// this is seeded from the ConsumeQueue files.
    pub len: i64,
}

#[derive(Debug)]
pub struct TopicState {
    pub queues: Vec<RwLock<QueueState>>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OffsetKey {
    group: String,
    topic: String,
    queue_id: i32,
}

type DedupMap = HashMap<(String, String), (i32, i64)>;
type DedupGroups = HashMap<usize, Vec<((String, String), (i32, i64))>>;

static APPLY_PERSIST_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPLY_REGISTER_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPLY_DEDUP_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPLY_INDEX_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPLY_CQ_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPLY_PHASE_BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_QUERIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_QUERY_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_MAPS_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_MSG_MAP_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_PHYSICAL_MAP_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_MAP_LOCK_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_LOG_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_FILE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static MSG_INDEX_QUERIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static MSG_INDEX_QUERY_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WRITER_ENCODE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WRITER_WRITE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static INDEX_LOG_PENDING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WRITER_SEND_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WRITER_RECV_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn writer_wait_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        WRITER_SEND_US.load(Ordering::Relaxed),
        WRITER_RECV_US.load(Ordering::Relaxed),
    )
}

pub fn index_log_pending() -> u64 {
    INDEX_LOG_PENDING.load(std::sync::atomic::Ordering::Relaxed)
}

pub fn writer_phase_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        WRITER_ENCODE_US.load(Ordering::Relaxed),
        WRITER_WRITE_US.load(Ordering::Relaxed),
    )
}

fn record_writer_phases(encode: u64, write: u64) {
    use std::sync::atomic::Ordering;
    WRITER_ENCODE_US.fetch_add(encode, Ordering::Relaxed);
    WRITER_WRITE_US.fetch_add(write, Ordering::Relaxed);
}

pub fn msg_index_query_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        MSG_INDEX_QUERIES.load(Ordering::Relaxed),
        MSG_INDEX_QUERY_US.load(Ordering::Relaxed),
    )
}

fn record_msg_index_query(micros: u64) {
    use std::sync::atomic::Ordering;
    MSG_INDEX_QUERIES.fetch_add(1, Ordering::Relaxed);
    MSG_INDEX_QUERY_US.fetch_add(micros, Ordering::Relaxed);
}

pub fn index_breakdown_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering;
    (
        INDEX_MAPS_US.load(Ordering::Relaxed),
        INDEX_LOG_US.load(Ordering::Relaxed),
        INDEX_FILE_US.load(Ordering::Relaxed),
    )
}

pub fn index_map_stats() -> (u64, u64, u64) {
    use std::sync::atomic::Ordering;
    (
        INDEX_MSG_MAP_US.load(Ordering::Relaxed),
        INDEX_PHYSICAL_MAP_US.load(Ordering::Relaxed),
        INDEX_MAP_LOCK_US.load(Ordering::Relaxed),
    )
}

fn record_index_breakdown(maps: u64, log: u64, file: u64) {
    use std::sync::atomic::Ordering;
    INDEX_MAPS_US.fetch_add(maps, Ordering::Relaxed);
    INDEX_LOG_US.fetch_add(log, Ordering::Relaxed);
    INDEX_FILE_US.fetch_add(file, Ordering::Relaxed);
}

pub fn index_query_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        INDEX_QUERIES.load(Ordering::Relaxed),
        INDEX_QUERY_US.load(Ordering::Relaxed),
    )
}

fn record_index_query(micros: u64) {
    use std::sync::atomic::Ordering;
    INDEX_QUERIES.fetch_add(1, Ordering::Relaxed);
    INDEX_QUERY_US.fetch_add(micros, Ordering::Relaxed);
}

pub fn apply_phase_stats() -> (u64, u64, u64, u64, u64, u64) {
    use std::sync::atomic::Ordering;
    (
        APPLY_PERSIST_US.load(Ordering::Relaxed),
        APPLY_REGISTER_US.load(Ordering::Relaxed),
        APPLY_DEDUP_US.load(Ordering::Relaxed),
        APPLY_INDEX_US.load(Ordering::Relaxed),
        APPLY_CQ_US.load(Ordering::Relaxed),
        APPLY_PHASE_BATCHES.load(Ordering::Relaxed),
    )
}

fn record_apply_phases(persist: u64, register: u64, dedup: u64, index: u64, cq: u64) {
    use std::sync::atomic::Ordering;
    APPLY_PERSIST_US.fetch_add(persist, Ordering::Relaxed);
    APPLY_REGISTER_US.fetch_add(register, Ordering::Relaxed);
    APPLY_DEDUP_US.fetch_add(dedup, Ordering::Relaxed);
    APPLY_INDEX_US.fetch_add(index, Ordering::Relaxed);
    APPLY_CQ_US.fetch_add(cq, Ordering::Relaxed);
    APPLY_PHASE_BATCHES.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Debug)]
struct HalfEntry {
    msg: StoredMessage,
    created_at_ms: i64,
    check_count: u32,
    last_check_ms: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct HalfStatus {
    pub tx_id: String,
    pub topic: String,
    pub created_at_ms: i64,
    pub check_count: u32,
    pub age_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct HalfEvent {
    msg: StoredMessage,
    state: String,
    created_at_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct OpEvent {
    msg_id: String,
    state: String,
    created_at_ms: i64,
    half_topic: String,
}

#[derive(Serialize, Deserialize)]
struct DelayEvent {
    msg: StoredMessage,
    due_at_ms: i64,
    state: String,
}

struct WriteJob {
    msg: StoredMessage,
    reply: SyncSender<Result<StoredMessage>>,
}

enum WriteCmd {
    Job(WriteJob),
    Batch {
        msgs: Vec<StoredMessage>,
        reply: SyncSender<Vec<Result<(StoredMessage, usize)>>>,
    },
    Sync(SyncSender<Result<()>>),
    Rebuild {
        msgs: Vec<StoredMessage>,
        reply: SyncSender<Result<Vec<StoredMessage>>>,
    },
}

struct CommitWriter {
    tx: Sender<WriteCmd>,
}

impl CommitWriter {
    fn submit(&self, msg: StoredMessage) -> Result<StoredMessage> {
        let (reply, rx) = mpsc::sync_channel(0);
        self.tx
            .send(WriteCmd::Job(WriteJob { msg, reply }))
            .map_err(|_| MqError::Store("commit writer stopped".into()))?;
        rx.recv()
            .map_err(|_| MqError::Store("commit writer reply lost".into()))?
    }

    fn sync(&self) -> Result<()> {
        let (reply, rx) = mpsc::sync_channel(0);
        self.tx
            .send(WriteCmd::Sync(reply))
            .map_err(|_| MqError::Store("commit writer stopped".into()))?;
        rx.recv()
            .map_err(|_| MqError::Store("commit writer reply lost".into()))?
    }

    fn rebuild(&self, msgs: Vec<StoredMessage>) -> Result<Vec<StoredMessage>> {
        let (reply, rx) = mpsc::sync_channel(0);
        self.tx
            .send(WriteCmd::Rebuild { msgs, reply })
            .map_err(|_| MqError::Store("commit writer stopped".into()))?;
        rx.recv()
            .map_err(|_| MqError::Store("commit writer rebuild reply lost".into()))?
    }

    fn submit_batch(&self, msgs: Vec<StoredMessage>) -> Result<(Vec<StoredMessage>, Vec<usize>)> {
        let (reply, rx) = mpsc::sync_channel(0);
        let send_started = Instant::now();
        self.tx
            .send(WriteCmd::Batch { msgs, reply })
            .map_err(|_| MqError::Store("commit writer stopped".into()))?;
        WRITER_SEND_US.fetch_add(
            send_started.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        let recv_started = Instant::now();
        let results = rx
            .recv()
            .map_err(|_| MqError::Store("commit writer batch reply lost".into()))?;
        WRITER_RECV_US.fetch_add(
            recv_started.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        let mut out = Vec::with_capacity(results.len());
        let mut lens = Vec::with_capacity(results.len());
        for result in results {
            let (msg, len) = result?;
            out.push(msg);
            lens.push(len);
        }
        Ok((out, lens))
    }
}

fn run_commit_writer(mut log: CommitLog, rx: Receiver<WriteCmd>) {
    loop {
        match rx.recv() {
            Ok(WriteCmd::Job(first)) => {
                let mut jobs = vec![first];
                while jobs.len() < 64 {
                    match rx.try_recv() {
                        Ok(WriteCmd::Job(job)) => jobs.push(job),
                        Ok(WriteCmd::Batch { msgs, reply }) => {
                            let _ = reply.send(append_msgs_batch(&mut log, msgs));
                        }
                        Ok(WriteCmd::Sync(reply)) => {
                            let _ = reply.send(log.sync());
                        }
                        Ok(WriteCmd::Rebuild { msgs, reply }) => {
                            let _ = reply.send(rebuild_log(&mut log, msgs));
                        }
                        Err(_) => break,
                    }
                }
                for job in jobs {
                    let mut msg = job.msg;
                    msg.physical_offset = log.len() as i64;
                    let payload = msg.encode();
                    match log.append(&payload) {
                        Ok(offset) => {
                            msg.physical_offset = offset.physical_offset as i64;
                            let _ = job.reply.send(Ok(msg));
                        }
                        Err(err) => {
                            let _ = job
                                .reply
                                .send(Err(MqError::Store(format!("append batch: {err}"))));
                        }
                    }
                }
            }
            Ok(WriteCmd::Batch { msgs, reply }) => {
                if !commit_coalesce_enabled() {
                    let _ = reply.send(append_msgs_batch(&mut log, msgs));
                    continue;
                }
                let mut batches = vec![(msgs, reply)];
                let mut total_msgs = batches[0].0.len();
                let max_messages = commit_coalesce_max();
                let mut pending = None;
                while batches.len() < 64 && total_msgs < max_messages {
                    match rx.try_recv() {
                        Ok(WriteCmd::Batch { msgs, reply }) => {
                            total_msgs += msgs.len();
                            batches.push((msgs, reply));
                        }
                        Ok(other) => {
                            pending = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                append_batches(&mut log, batches);
                if let Some(cmd) = pending {
                    handle_write_cmd(&mut log, cmd);
                }
            }
            Ok(WriteCmd::Sync(reply)) => {
                let _ = reply.send(log.sync());
            }
            Ok(WriteCmd::Rebuild { msgs, reply }) => {
                let _ = reply.send(rebuild_log(&mut log, msgs));
            }
            Err(_) => break,
        }
    }
}

fn commit_coalesce_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("MQ_COMMIT_COALESCE").as_deref() != Ok("0"))
}

fn commit_coalesce_max() -> usize {
    static MAX: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAX.get_or_init(|| {
        std::env::var("MQ_COMMIT_COALESCE_MAX")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .unwrap_or(4096)
    })
}

fn handle_write_cmd(log: &mut CommitLog, cmd: WriteCmd) {
    match cmd {
        WriteCmd::Job(job) => {
            let mut msg = job.msg;
            msg.physical_offset = log.len() as i64;
            let payload = msg.encode();
            match log.append(&payload) {
                Ok(offset) => {
                    msg.physical_offset = offset.physical_offset as i64;
                    let _ = job.reply.send(Ok(msg));
                }
                Err(err) => {
                    let _ = job
                        .reply
                        .send(Err(MqError::Store(format!("append batch: {err}"))));
                }
            }
        }
        WriteCmd::Batch { msgs, reply } => {
            let _ = reply.send(append_msgs_batch(log, msgs));
        }
        WriteCmd::Sync(reply) => {
            let _ = reply.send(log.sync());
        }
        WriteCmd::Rebuild { msgs, reply } => {
            let _ = reply.send(rebuild_log(log, msgs));
        }
    }
}

#[allow(clippy::type_complexity)]
fn append_batches(
    log: &mut CommitLog,
    batches: Vec<(
        Vec<StoredMessage>,
        SyncSender<Vec<Result<(StoredMessage, usize)>>>,
    )>,
) {
    let lengths: Vec<usize> = batches.iter().map(|(msgs, _)| msgs.len()).collect();
    let replies: Vec<SyncSender<Vec<Result<(StoredMessage, usize)>>>> =
        batches.iter().map(|(_, reply)| reply.clone()).collect();
    let mut all = Vec::with_capacity(lengths.iter().sum());
    for (msgs, _) in batches {
        all.extend(msgs);
    }
    let mut results = append_msgs_batch(log, all).into_iter();
    for (reply, len) in replies.into_iter().zip(lengths) {
        let chunk: Vec<Result<(StoredMessage, usize)>> = results.by_ref().take(len).collect();
        let _ = reply.send(chunk);
    }
}

fn append_msgs_batch(
    log: &mut CommitLog,
    msgs: Vec<StoredMessage>,
) -> Vec<Result<(StoredMessage, usize)>> {
    let encode_started = Instant::now();
    // The physical offset is part of the encoded message, so it has to be known
    // before the record is written. Records are contiguous: predict each
    // message's offset from the current log length plus the preceding records.
    let mut cursor = log.len();
    let payloads: Vec<Vec<u8>> = msgs
        .iter()
        .map(|msg| {
            let payload = msg.encode_at(cursor as i64);
            cursor += (mq_store::RECORD_HEADER_LEN + payload.len()) as u64;
            payload
        })
        .collect();
    let encode_us = encode_started.elapsed().as_micros() as u64;
    let lens: Vec<usize> = payloads.iter().map(|payload| payload.len()).collect();
    let write_started = Instant::now();
    let appended = log.append_batch(&payloads);
    record_writer_phases(encode_us, write_started.elapsed().as_micros() as u64);
    match appended {
        Ok(offsets) => msgs
            .into_iter()
            .zip(offsets)
            .zip(lens)
            .map(|((mut msg, offset), len)| {
                msg.physical_offset = offset.physical_offset as i64;
                Ok((msg, len))
            })
            .collect(),
        Err(err) => msgs
            .into_iter()
            .map(|_| Err(MqError::Store(format!("append batch: {err}"))))
            .collect(),
    }
}

fn rebuild_log(log: &mut CommitLog, msgs: Vec<StoredMessage>) -> Result<Vec<StoredMessage>> {
    log.truncate()?;
    let mut out = Vec::with_capacity(msgs.len());
    for mut msg in msgs {
        let payload = msg.encode();
        let offset = log.append(&payload)?;
        msg.physical_offset = offset.physical_offset as i64;
        out.push(msg);
    }
    Ok(out)
}

pub enum ReplicaCmd {
    Add(std::net::TcpStream),
    Frame(Vec<u8>),
}

/// 4.9.8 internal topic for delayed messages.
pub const SCHEDULE_TOPIC: &str = "SCHEDULE_TOPIC_XXXX";

/// 4.9.8 delay level ladder (seconds), levels 1..=18.
const DELAY_LEVEL_SECONDS: [i64; 18] = [
    1, 5, 10, 30, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 1200, 1800, 3600, 7200,
];

/// Smallest 4.9.8 delay level that covers `delay_ms` (18 = 2h cap).
pub fn schedule_level_for_delay_ms(delay_ms: i64) -> i32 {
    let delay_seconds = (delay_ms + 999) / 1000;
    for (index, seconds) in DELAY_LEVEL_SECONDS.iter().enumerate() {
        if delay_seconds <= *seconds {
            return index as i32 + 1;
        }
    }
    18
}

/// (topic, queue) -> positions with their store timestamps (lazy startup).
type TimeIndex = HashMap<(String, i32), Vec<(i64, i64, i64)>>;

thread_local! {
    /// Reused commitlog encode buffer: one allocation per worker thread instead
    /// of one per appended message.
    static ENCODE_BUF: std::cell::RefCell<Vec<u8>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

/// Message id and physical-offset lookups share one lock: every append has to
/// update both, so a single acquisition halves the lock traffic on the hot path.
#[derive(Default)]
struct MessageIndexMaps {
    by_id: HashMap<String, (String, i32, i64)>,
    by_physical: HashMap<i64, (String, i32, i64)>,
}

pub struct BrokerStore {
    topics: RwLock<HashMap<String, Arc<RwLock<TopicState>>>>,
    /// Per-topic permission bits (R799): 4 = read, 6 = read+write.
    topic_perms: RwLock<HashMap<String, u8>>,
    offsets: RwLock<HashMap<OffsetKey, i64>>,
    offset_log: Option<Mutex<CommitLog>>,
    queue_nums: i32,
    next_physical: AtomicI64,
    append_count: AtomicI64,
    retained_dropped: AtomicU64,
    logs: Vec<Mutex<CommitLog>>,
    writer: Option<CommitWriter>,
    shards: usize,
    half_log: Option<Mutex<CommitLog>>,
    op_log: Option<Mutex<CommitLog>>,
    retry_log: Option<Mutex<CommitLog>>,
    delay_log: Option<Mutex<CommitLog>>,
    consumers: RwLock<HashMap<String, HashMap<String, Instant>>>,
    consumer_models: RwLock<HashMap<String, String>>,
    consumer_addrs: RwLock<HashMap<String, String>>,
    producers: RwLock<HashMap<String, HashMap<String, Instant>>>,
    producer_addrs: RwLock<HashMap<String, String>>,
    extra_groups: RwLock<std::collections::HashSet<String>>,
    half: RwLock<HashMap<String, HalfEntry>>,
    op_done: RwLock<std::collections::HashSet<String>>,
    dedup: Vec<Mutex<DedupMap>>,
    retry_counts: RwLock<HashMap<String, i32>>,
    message_indexes: parking_lot::RwLock<MessageIndexMaps>,
    time_index: parking_lot::RwLock<TimeIndex>,
    index_log: Option<Arc<Mutex<CommitLog>>>,
    index_log_tx: Option<SyncSender<Vec<Vec<u8>>>>,
    index_log_enabled: bool,
    index_file: Option<Mutex<IndexFile>>,

    subscriptions: RwLock<HashMap<(String, String), (String, String)>>,
    /// Lite push consumer subscriptions: (group, bind topic) -> lite topics.
    lite_subscriptions: RwLock<HashMap<(String, String), std::collections::BTreeSet<String>>>,
    delayed: RwLock<HashMap<String, (StoredMessage, i64)>>,
    /// msg ids whose SCHEDULE_TOPIC_XXXX copy must be ignored on recovery.
    schedule_recalled: RwLock<std::collections::HashSet<String>>,
    cq: RwLock<HashMap<(String, i32), Mutex<ConsumeQueue>>>,
    cq_root: Option<PathBuf>,
    cq_segment_entries: AtomicU64,
    /// RocketMQ names CQ segments by byte offset; enabled with the RocketMQ
    /// commitlog format.
    cq_byte_offset_names: bool,
    replicas: Mutex<Vec<std::net::TcpStream>>,
    replica_tx: Mutex<Option<Sender<ReplicaCmd>>>,
    /// Highest acked physical offset across replicas (reporting only).
    replica_acked: Arc<AtomicI64>,
    replica_ack_events: Arc<AtomicI64>,
    /// Store root (abort marker / checkpoint live here).
    root: PathBuf,
    /// Set by `abort()`: every later write fails until `clear_abort()`.
    aborted: AtomicBool,
    /// True when the last open restored the state from `snapshot.bin`.
    snapshot_restored: AtomicBool,
    /// True when this store was opened with the lazy startup path.
    lazy: bool,
    abort_reason: RwLock<Option<String>>,
    /// Per-replica highest acked physical offset, used for quorum accounting.
    replica_ack_slots: Arc<Mutex<Vec<Arc<AtomicI64>>>>,
    replica_active: Arc<AtomicBool>,
    sync_replicate: AtomicBool,
    sync_flush: AtomicBool,
    replica_timeout_ms: AtomicU64,
    replica_quorum: AtomicUsize,
    notify: Notify,
}

impl BrokerStore {
    pub fn new(queue_nums: i32) -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            topic_perms: RwLock::new(HashMap::new()),
            offsets: RwLock::new(HashMap::new()),
            offset_log: None,
            queue_nums: queue_nums.max(1),
            next_physical: AtomicI64::new(0),
            append_count: AtomicI64::new(0),
            retained_dropped: AtomicU64::new(0),
            logs: Vec::new(),
            writer: None,
            shards: 1,
            half_log: None,
            op_log: None,
            retry_log: None,
            delay_log: None,
            consumers: RwLock::new(HashMap::new()),
            consumer_models: RwLock::new(HashMap::new()),
            consumer_addrs: RwLock::new(HashMap::new()),
            producers: RwLock::new(HashMap::new()),
            producer_addrs: RwLock::new(HashMap::new()),
            extra_groups: RwLock::new(std::collections::HashSet::new()),
            half: RwLock::new(HashMap::new()),
            op_done: RwLock::new(std::collections::HashSet::new()),
            dedup: (0..16).map(|_| Mutex::new(HashMap::new())).collect(),
            retry_counts: RwLock::new(HashMap::new()),
            message_indexes: parking_lot::RwLock::new(MessageIndexMaps::default()),
            time_index: parking_lot::RwLock::new(HashMap::new()),
            index_log: None,
            index_log_tx: None,
            index_log_enabled: true,
            index_file: None,

            subscriptions: RwLock::new(HashMap::new()),
            lite_subscriptions: RwLock::new(HashMap::new()),
            delayed: RwLock::new(HashMap::new()),
            schedule_recalled: RwLock::new(std::collections::HashSet::new()),
            cq: RwLock::new(HashMap::new()),
            cq_root: None,
            cq_segment_entries: AtomicU64::new(300_000),
            cq_byte_offset_names: false,
            replicas: Mutex::new(Vec::new()),
            replica_tx: Mutex::new(None),
            replica_acked: Arc::new(AtomicI64::new(0)),
            replica_ack_events: Arc::new(AtomicI64::new(0)),
            replica_ack_slots: Arc::new(Mutex::new(Vec::new())),
            root: PathBuf::new(),
            aborted: AtomicBool::new(false),
            snapshot_restored: AtomicBool::new(false),
            lazy: lazy_requested(),
            abort_reason: RwLock::new(None),
            replica_active: Arc::new(AtomicBool::new(false)),
            sync_replicate: AtomicBool::new(false),
            sync_flush: AtomicBool::new(false),
            replica_timeout_ms: AtomicU64::new(1000),
            replica_quorum: AtomicUsize::new(1),
            notify: Notify::new(),
        }
    }

    /// Open a persistent store and rebuild the topic/queue view from the
    /// sharded CommitLogs. Default to 4 shards.
    pub fn open(root: impl AsRef<Path>, queue_nums: i32) -> Result<Self> {
        Self::open_sharded(root, queue_nums, 4)
    }

    /// Lazy startup prototype (G4): skip the commitlog replay and seed each
    /// queue's logical length from its ConsumeQueue files. Messages are then
    /// served on demand through the CQ index. Retention/index details that need
    /// the full in-memory message list are degraded in this mode.
    pub fn open_lazy(root: impl AsRef<Path>, queue_nums: i32, shards: usize) -> Result<Self> {
        LAZY_STARTUP.with(|flag| flag.set(true));
        let _guard = LazyGuard;
        Self::open_sharded(root, queue_nums, shards)
    }

    /// Lazy startup with the broker's explicit storage options (shards,
    /// segment size, index settings, commitlog framing).
    #[allow(clippy::too_many_arguments)]
    pub fn open_lazy_with_options(
        root: impl AsRef<Path>,
        queue_nums: i32,
        shards: usize,
        group_commit: bool,
        segment_bytes: u64,
        index_enabled: bool,
        index_log_enabled: bool,
        index_log_async: bool,
        commitlog_format: mq_store::RecordFormat,
    ) -> Result<Self> {
        LAZY_STARTUP.with(|flag| flag.set(true));
        let _guard = LazyGuard;
        Self::open_sharded_with_group_segment_opts_format(
            root,
            queue_nums,
            shards,
            group_commit,
            segment_bytes,
            index_enabled,
            index_log_enabled,
            index_log_async,
            commitlog_format,
        )
    }

    /// Whether this store was opened in lazy startup mode.
    /// The store root directory (used by the admin disk-usage stats).
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn lazy_mode(&self) -> bool {
        self.lazy
    }

    /// Open `shards` CommitLogs, sharded by `queue_id % shards`.
    pub fn open_sharded(root: impl AsRef<Path>, queue_nums: i32, shards: usize) -> Result<Self> {
        Self::open_sharded_with_group(root, queue_nums, shards, false)
    }

    /// Open with an optional single-writer group-commit thread.
    pub fn open_sharded_with_group(
        root: impl AsRef<Path>,
        queue_nums: i32,
        shards: usize,
        group_commit: bool,
    ) -> Result<Self> {
        Self::open_sharded_with_group_segment(
            root,
            queue_nums,
            shards,
            group_commit,
            256 * 1024 * 1024,
        )
    }

    pub fn open_sharded_with_group_segment(
        root: impl AsRef<Path>,
        queue_nums: i32,
        shards: usize,
        group_commit: bool,
        segment_bytes: u64,
    ) -> Result<Self> {
        Self::open_sharded_with_group_segment_opts(
            root,
            queue_nums,
            shards,
            group_commit,
            segment_bytes,
            true,
            true,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_sharded_with_group_segment_opts(
        root: impl AsRef<Path>,
        queue_nums: i32,
        shards: usize,
        group_commit: bool,
        segment_bytes: u64,
        index_enabled: bool,
        index_log_enabled: bool,
        index_log_async: bool,
    ) -> Result<Self> {
        Self::open_sharded_with_group_segment_opts_format(
            root,
            queue_nums,
            shards,
            group_commit,
            segment_bytes,
            index_enabled,
            index_log_enabled,
            index_log_async,
            mq_store::RecordFormat::MqRust,
        )
    }

    /// Like [`Self::open_sharded_with_group_segment_opts`], but lets the caller
    /// pick the commitlog record framing. Only the message commitlog shards use
    /// it; metadata logs (half/retry/delay/index/offsets) keep the MQR1 framing
    /// because they store JSON/structured payloads rather than RocketMQ messages.
    #[allow(clippy::too_many_arguments)]
    pub fn open_sharded_with_group_segment_opts_format(
        root: impl AsRef<Path>,
        queue_nums: i32,
        shards: usize,
        group_commit: bool,
        segment_bytes: u64,
        index_enabled: bool,
        index_log_enabled: bool,
        index_log_async: bool,
        commitlog_format: mq_store::RecordFormat,
    ) -> Result<Self> {
        let root = root.as_ref();
        std::fs::create_dir_all(root)?;
        let cq_root = Some(root.to_path_buf());
        let shards = shards.max(1);
        let open_started = Instant::now();
        let profile_open = std::env::var("MQ_PROFILE_OPEN").as_deref() == Ok("1");
        let mark = |label: &str| {
            if profile_open {
                eprintln!("[open] {label}: {}ms", open_started.elapsed().as_millis());
            }
        };
        let mut records: Vec<StoredMessage> = Vec::new();
        let mut logs = Vec::with_capacity(shards);
        let mut writer = None;
        if shards == 1 && group_commit {
            let mut log = if lazy_requested() {
                // Lazy startup trusts the persisted data and must not scan or
                // recover every commitlog record just to boot.
                CommitLog::open_dir_unrecovered_with_format(
                    Self::commitlog_dir(root, 0, 1, commitlog_format),
                    segment_bytes,
                    commitlog_format,
                )?
            } else {
                CommitLog::open_dir_with_format(
                    Self::commitlog_dir(root, 0, 1, commitlog_format),
                    segment_bytes,
                    commitlog_format,
                )?
            };
            if !lazy_requested() {
                {
                    let records = &mut records;
                    log.scan_each(|payload| {
                        match StoredMessage::decode(payload)
                            .map(|(msg, _)| msg)
                            .or_else(|_| serde_json::from_slice::<StoredMessage>(payload))
                        {
                            Ok(msg) => records.push(msg),
                            Err(err) => {
                                tracing::warn!(error = %err, "skip corrupt broker store record");
                            }
                        }
                    })?;
                }
            }
            let (tx, rx) = mpsc::channel();
            std::thread::spawn(move || run_commit_writer(log, rx));
            writer = Some(CommitWriter { tx });
        } else {
            for i in 0..shards {
                let mut log = if lazy_requested() {
                    CommitLog::open_dir_unrecovered_with_format(
                        Self::commitlog_dir(root, i, shards, commitlog_format),
                        segment_bytes,
                        commitlog_format,
                    )?
                } else {
                    CommitLog::open_dir_with_format(
                        Self::commitlog_dir(root, i, shards, commitlog_format),
                        segment_bytes,
                        commitlog_format,
                    )?
                };
                if !lazy_requested() {
                    {
                        let records = &mut records;
                        log.scan_each(|payload| match StoredMessage::decode(payload)
                    .map(|(msg, _)| msg)
                    .or_else(|_| serde_json::from_slice::<StoredMessage>(payload))
                {
                    Ok(msg) => records.push(msg),
                    Err(err) => {
                        tracing::warn!(error = %err, "skip corrupt broker store record");
                    }
                })?;
                    }
                }
                logs.push(Mutex::new(log));
            }
        }
        mark("commitlogs-opened");
        let mut half_log = CommitLog::open_dir(root.join("half"), segment_bytes)?;
        let half_records = half_log.scan()?;
        let mut op_log = CommitLog::open_dir(root.join("op_half"), segment_bytes)?;
        let _op_records = op_log.scan()?;
        let mut retry_log = CommitLog::open_dir(root.join("retry"), segment_bytes)?;
        let retry_records = retry_log.scan()?;
        let mut delay_log = CommitLog::open_dir(root.join("delay"), segment_bytes)?;
        let delay_records = delay_log.scan()?;
        // The message index log used to live in `<root>/index`, which collides
        // with RocketMQ's IndexFile directory. Move the legacy metadata log to
        // `index_log` before opening either of them.
        let index_log_dir = root.join("index_log");
        let legacy_index_dir = root.join("index");
        if !index_log_dir.exists() && legacy_index_dir.is_dir() {
            let candidate = legacy_index_dir.join("00000000000000000000");
            let is_mqrust_log = std::fs::read(&candidate)
                .map(|bytes| bytes.len() >= 4 && bytes[0..4] == [0x4D, 0x51, 0x52, 0x31])
                .unwrap_or(false);
            if is_mqrust_log {
                std::fs::rename(&legacy_index_dir, &index_log_dir)?;
            }
        }
        let mut index_log = if lazy_requested() {
            // Recovering the index log scans one record per message; a lazy
            // start does not read it, so open it without recovery.
            CommitLog::open_dir_unrecovered_with_format(
                root.join("index_log"),
                segment_bytes,
                mq_store::RecordFormat::MqRust,
            )?
        } else {
            CommitLog::open_dir(root.join("index_log"), segment_bytes)?
        };
        // The index log mirrors every message; a lazy start does not need the
        // id→(topic,queue,offset) map, and scanning it would dominate boot.
        let index_records = if lazy_requested() {
            Vec::new()
        } else {
            index_log.scan()?
        };
        let mut offset_log = CommitLog::open_dir(root.join("offsets"), segment_bytes)?;
        let offset_records = offset_log.scan()?;
        let (index_slots, index_entries) = index_capacity();
        let mut store = Self {
            topics: RwLock::new(HashMap::new()),
            topic_perms: RwLock::new(HashMap::new()),
            offsets: RwLock::new(HashMap::new()),
            offset_log: Some(Mutex::new(offset_log)),
            queue_nums: queue_nums.max(1),
            next_physical: AtomicI64::new(0),
            append_count: AtomicI64::new(0),
            retained_dropped: AtomicU64::new(0),
            logs,
            writer,
            shards,
            half_log: Some(Mutex::new(half_log)),
            op_log: Some(Mutex::new(op_log)),
            retry_log: Some(Mutex::new(retry_log)),
            delay_log: Some(Mutex::new(delay_log)),
            consumers: RwLock::new(HashMap::new()),
            consumer_models: RwLock::new(HashMap::new()),
            consumer_addrs: RwLock::new(HashMap::new()),
            producers: RwLock::new(HashMap::new()),
            producer_addrs: RwLock::new(HashMap::new()),
            extra_groups: RwLock::new(std::collections::HashSet::new()),
            half: RwLock::new(HashMap::new()),
            op_done: RwLock::new(std::collections::HashSet::new()),
            dedup: (0..16).map(|_| Mutex::new(HashMap::new())).collect(),
            retry_counts: RwLock::new(HashMap::new()),
            message_indexes: parking_lot::RwLock::new(MessageIndexMaps::default()),
            time_index: parking_lot::RwLock::new(HashMap::new()),
            index_log: Some(Arc::new(Mutex::new(index_log))),
            index_log_tx: None,
            index_log_enabled,
            index_file: if index_enabled && !lazy_requested() {
                // RocketMQ keeps index files under `index/` with a 20-digit
                // name; the historical mq-rust path was a single `indexfile`.
                let index_path = if commitlog_format == mq_store::RecordFormat::RocketMq {
                    let index_dir = root.join("index");
                    std::fs::create_dir_all(&index_dir)?;
                    let rocketmq_path = index_dir.join("00000000000000000000");
                    let legacy = root.join("indexfile");
                    if !rocketmq_path.exists() && legacy.exists() {
                        let _ = std::fs::rename(&legacy, &rocketmq_path);
                    }
                    rocketmq_path
                } else {
                    root.join("indexfile")
                };
                Some(Mutex::new(IndexFile::open_with_capacity(
                    index_path,
                    index_slots,
                    index_entries,
                )?))
            } else {
                None
            },

            subscriptions: RwLock::new(HashMap::new()),
            lite_subscriptions: RwLock::new(HashMap::new()),
            delayed: RwLock::new(HashMap::new()),
            schedule_recalled: RwLock::new(std::collections::HashSet::new()),
            cq: RwLock::new(HashMap::new()),
            cq_root,
            cq_segment_entries: AtomicU64::new(300_000),
            cq_byte_offset_names: commitlog_format == mq_store::RecordFormat::RocketMq,
            replicas: Mutex::new(Vec::new()),
            replica_tx: Mutex::new(None),
            replica_acked: Arc::new(AtomicI64::new(0)),
            replica_ack_events: Arc::new(AtomicI64::new(0)),
            replica_ack_slots: Arc::new(Mutex::new(Vec::new())),
            root: root.to_path_buf(),
            aborted: AtomicBool::new(false),
            snapshot_restored: AtomicBool::new(false),
            lazy: lazy_requested(),
            abort_reason: RwLock::new(None),
            replica_active: Arc::new(AtomicBool::new(false)),
            sync_replicate: AtomicBool::new(false),
            sync_flush: AtomicBool::new(false),
            replica_timeout_ms: AtomicU64::new(1000),
            replica_quorum: AtomicUsize::new(1),
            notify: Notify::new(),
        };
        mark("store-constructed");
        let mut index = std::collections::HashMap::new();
        for payload in index_records {
            if let Ok((id, topic, queue, offset)) =
                serde_json::from_slice::<(String, String, i32, i64)>(&payload)
            {
                index.insert(id, (topic, queue, offset));
            }
        }
        store.message_indexes.write().by_id = index;
        let mut physical = HashMap::new();
        let topics: Vec<_> = store.topics.read().unwrap().values().cloned().collect();
        for topic in topics {
            let topic = topic.read().unwrap();
            for queue in &topic.queues {
                let queue = queue.read().unwrap();
                for msg in &queue.messages {
                    physical.insert(
                        msg.physical_offset,
                        (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                    );
                }
            }
        }
        store.message_indexes.write().by_physical = physical;
        for payload in offset_records {
            if let Ok((group, topic, queue_id, offset)) =
                serde_json::from_slice::<(String, String, i32, i64)>(&payload)
            {
                store.offsets.write().unwrap().insert(
                    OffsetKey {
                        group,
                        topic,
                        queue_id,
                    },
                    offset,
                );
            }
        }
        store.compact_metadata()?;
        for payload in retry_records {
            if let Ok((origin, count)) = serde_json::from_slice::<(String, i32)>(&payload) {
                store.retry_counts.write().unwrap().insert(origin, count);
            }
        }
        for payload in delay_records {
            if let Ok(event) = serde_json::from_slice::<DelayEvent>(&payload) {
                let mut delayed = store.delayed.write().unwrap();
                if event.state == "scheduled" {
                    delayed.insert(event.msg.msg_id.clone(), (event.msg, event.due_at_ms));
                } else {
                    delayed.remove(&event.msg.msg_id);
                }
            }
        }
        for payload in half_records {
            let Ok(event) = serde_json::from_slice::<HalfEvent>(&payload) else {
                continue;
            };
            match event.state.as_str() {
                "prepared" => {
                    store.half.write().unwrap().insert(
                        event.msg.msg_id.clone(),
                        HalfEntry {
                            msg: event.msg,
                            created_at_ms: event.created_at_ms,
                            check_count: 0,
                            last_check_ms: 0,
                        },
                    );
                }
                "committed" | "rolled_back" => {
                    store.half.write().unwrap().remove(&event.msg.msg_id);
                }
                _ => {}
            }
        }
        let lazy = lazy_requested();
        let snapshot_loaded = if lazy {
            store.load_retention();
            store.load_lazy_queues()?
        } else {
            store.load_snapshot_if_current()
        };
        let records = if lazy || snapshot_loaded {
            Vec::new()
        } else {
            records
        };
        mark(if lazy { "lazy-queues" } else { "replay" });
        for msg in records {
            store.append_restored(msg)?;
        }
        store.load_retention();
        store.load_topic_perms();
        store.load_admin_meta();
        store.load_abort_marker();
        store.load_schedule_recalled();
        store.repair_cq()?;
        mark("cq-repaired");
        store.recover_delayed_from_schedule();
        mark("delayed-recovered");
        if std::env::var("MQ_COMPACT_COMMITLOG").as_deref() == Ok("1") {
            store.compact_commitlogs_exact()?;
            store.repair_cq_force()?;
        }
        mark("ready");
        if let Ok((op_messages, _, _)) = store.read(mq_txn::OP_TOPIC, 0, 0, 100_000) {
            let mut done = store.op_done.write().unwrap();
            for msg in op_messages {
                if let Some(id) =
                    mq_protocol::message::property_value(&msg.properties, "HALF_MSG_ID")
                {
                    done.insert(id);
                }
            }
        }
        if index_log_async && index_log_enabled {
            if let Some(log) = store.index_log.as_ref().map(Arc::clone) {
                let (tx, rx) = mpsc::sync_channel::<Vec<Vec<u8>>>(256);
                std::thread::spawn(move || {
                    while let Ok(payloads) = rx.recv() {
                        if let Ok(ms) = std::env::var("MQ_INDEX_LOG_DELAY_MS") {
                            if let Ok(ms) = ms.parse::<u64>() {
                                std::thread::sleep(std::time::Duration::from_millis(ms));
                            }
                        }
                        let mut log = log.lock().unwrap();
                        let _ = log.append_batch(&payloads);
                        INDEX_LOG_PENDING.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                    }
                });
                store.index_log_tx = Some(tx);
            }
        }
        Ok(store)
    }

    pub fn compact_now(&self) -> Result<()> {
        self.compact_commitlogs_exact()?;
        self.repair_cq_force()
    }

    fn repair_cq_force(&self) -> Result<()> {
        if let Some(root) = &self.cq_root {
            let _ = std::fs::remove_dir_all(root.join("cq"));
        }
        self.cq.write().unwrap().clear();
        self.repair_cq()
    }

    fn compact_commitlogs_exact(&self) -> Result<()> {
        if self.logs.is_empty() && self.writer.is_none() {
            tracing::warn!("exact commitlog compaction needs a storage log");
            return Ok(());
        }
        let root = self
            .cq_root
            .clone()
            .ok_or_else(|| MqError::Store("missing store root".into()))?;
        let mut per_shard: Vec<Vec<StoredMessage>> = vec![Vec::new(); self.shards];
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (_, state) in &topics {
            let state = state.read().unwrap();
            for (queue_id, queue) in state.queues.iter().enumerate() {
                for msg in &queue.read().unwrap().messages {
                    let shard = (queue_id as i32).rem_euclid(self.shards as i32) as usize;
                    per_shard[shard].push(msg.clone());
                }
            }
        }
        let mut offsets = std::collections::HashMap::new();
        if let Some(writer) = &self.writer {
            let mut messages: Vec<StoredMessage> = per_shard.into_iter().flatten().collect();
            messages.sort_by_key(|msg| msg.physical_offset);
            for msg in writer.rebuild(messages)? {
                offsets.insert((msg.topic.clone(), msg.msg_id.clone()), msg.physical_offset);
            }
        } else {
            for (shard, mut messages) in per_shard.into_iter().enumerate() {
                messages.sort_by_key(|msg| msg.physical_offset);
                let path = root.join(format!("commitlog-{shard}"));
                let tmp = root.join(format!("commitlog-{shard}.compact"));
                let _ = std::fs::remove_dir_all(&tmp);
                let mut log = CommitLog::open_dir(&tmp, 256 * 1024 * 1024)?;
                for msg in &messages {
                    let payload = msg.encode();
                    let appended = log.append(&payload)?;
                    offsets.insert(
                        (msg.topic.clone(), msg.msg_id.clone()),
                        appended.physical_offset as i64,
                    );
                }
                drop(log);
                let _ = std::fs::remove_dir_all(&path);
                let _ = std::fs::remove_file(&path);
                for index in 1..16 {
                    let _ = std::fs::remove_file(format!("{}.{}", path.display(), index));
                }
                std::fs::rename(&tmp, &path)?;
                let reopened = CommitLog::open_dir(&path, 256 * 1024 * 1024)?;
                *self.logs[shard].lock().unwrap() = reopened;
            }
        }
        for (_, state) in &topics {
            let state = state.read().unwrap();
            for queue in &state.queues {
                let mut queue = queue.write().unwrap();
                for msg in &mut queue.messages {
                    if let Some(offset) = offsets.get(&(msg.topic.clone(), msg.msg_id.clone())) {
                        msg.physical_offset = *offset;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn queue_nums(&self) -> i32 {
        self.queue_nums
    }

    /// Drop the oldest messages so each queue holds at most `max_messages`.
    /// Returns the number of dropped messages.
    pub fn retain(&self, max_messages: usize, max_bytes: u64, max_age_ms: i64) -> Result<usize> {
        if max_messages == 0 && max_bytes == 0 && max_age_ms == 0 {
            return Ok(0);
        }
        if self.lazy {
            // Lazy startup has no in-memory messages, so the limits are
            // derived from the on-demand time/size index (built here if a
            // bytes/age limit is active).
            if max_messages == 0 && max_bytes == 0 && max_age_ms == 0 {
                return Ok(0);
            }
            if max_bytes > 0 || max_age_ms > 0 {
                self.ensure_lazy_id_index();
            }
            let topics: Vec<_> = self
                .topics
                .read()
                .unwrap()
                .iter()
                .map(|(name, topic)| (name.clone(), Arc::clone(topic)))
                .collect();
            let mut dropped = 0usize;
            for (name, topic) in topics {
                let topic = topic.read().unwrap();
                for (queue_id, queue) in topic.queues.iter().enumerate() {
                    let mut queue = queue.write().unwrap();
                    let len = queue.len;
                    let mut drop = 0usize;
                    if max_messages > 0 && len > max_messages as i64 {
                        drop = (len - max_messages as i64) as usize;
                    }
                    let entries = self
                        .time_index
                        .read()
                        .get(&(name.clone(), queue_id as i32))
                        .cloned()
                        .unwrap_or_default();
                    if !entries.is_empty() {
                        if max_bytes > 0 {
                            let mut total: u64 =
                                entries.iter().map(|(_, _, size)| *size as u64).sum();
                            let mut by_bytes = 0usize;
                            while total > max_bytes && by_bytes < entries.len() {
                                total -= entries[by_bytes].2 as u64;
                                by_bytes += 1;
                            }
                            drop = drop.max(by_bytes);
                        }
                        if max_age_ms > 0 {
                            let cutoff = mq_common::now_ms() - max_age_ms;
                            let by_age =
                                entries.partition_point(|(_, stored_at, _)| *stored_at < cutoff);
                            drop = drop.max(by_age);
                        }
                    }
                    if drop == 0 {
                        continue;
                    }
                    if self
                        .drop_cq_prefix(&name, queue_id as i32, len as usize, drop)
                        .unwrap_or(false)
                    {
                        queue.base_offset += drop as i64;
                        queue.len -= drop as i64;
                        dropped += drop;
                    }
                }
            }
            if dropped > 0 {
                self.retained_dropped
                    .fetch_add(dropped as u64, Ordering::Relaxed);
                self.persist_retention();
                tracing::info!(dropped, "lazy retention dropped CQ head");
            }
            return Ok(dropped);
        }
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(name, topic)| (name.clone(), Arc::clone(topic)))
            .collect();
        let mut dropped = 0usize;
        let mut needs_repair = false;
        for (name, topic) in topics {
            let topic = topic.read().unwrap();
            for (queue_id, queue) in topic.queues.iter().enumerate() {
                let mut queue = queue.write().unwrap();
                let len = queue.messages.len();
                let mut drop = 0usize;
                if max_messages > 0 && len > max_messages {
                    drop = len - max_messages;
                }
                if max_bytes > 0 {
                    let mut total: u64 = queue.messages.iter().map(|m| m.body.len() as u64).sum();
                    let mut by_bytes = 0usize;
                    while total > max_bytes && by_bytes < len {
                        total -= queue.messages[by_bytes].body.len() as u64;
                        by_bytes += 1;
                    }
                    drop = drop.max(by_bytes);
                }
                if max_age_ms > 0 {
                    let cutoff = mq_common::now_ms() - max_age_ms;
                    let mut by_age = 0usize;
                    while by_age < len && queue.messages[by_age].born_timestamp < cutoff {
                        by_age += 1;
                    }
                    drop = drop.max(by_age);
                }
                if drop > 0 {
                    queue.messages.drain(0..drop);
                    queue.base_offset += drop as i64;
                    queue.len = (queue.len - drop as i64).max(0);
                    dropped += drop;
                    match self.drop_cq_prefix(&name, queue_id as i32, len, drop) {
                        Ok(true) => {}
                        _ => needs_repair = true,
                    }
                }
            }
        }
        if dropped > 0 {
            self.retained_dropped
                .fetch_add(dropped as u64, Ordering::Relaxed);
            if needs_repair {
                self.repair_cq()?;
            }
            self.persist_retention();
            let freed = self.trim_commitlogs();
            tracing::info!(dropped, freed, "retained messages dropped");
        }
        Ok(dropped)
    }

    fn drop_cq_prefix(
        &self,
        topic: &str,
        queue_id: i32,
        old_len: usize,
        drop: usize,
    ) -> Result<bool> {
        let Some(path) = self.cq_path(topic, queue_id) else {
            return Ok(false);
        };
        let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
        let key = (topic.to_string(), queue_id);
        let mut map = self.cq.write().unwrap();
        if !map.contains_key(&key) {
            match ConsumeQueue::open_with_segment_naming(&path, segment, self.cq_byte_offset_names)
            {
                Ok(cq) => {
                    map.insert(key.clone(), Mutex::new(cq));
                }
                Err(_) => return Ok(false),
            }
        }
        let handle = map.get(&key).unwrap();
        let mut cq = handle.lock().unwrap();
        if cq.len() as usize != old_len {
            return Ok(false);
        }
        cq.drop_prefix(drop as u64)?;
        Ok(true)
    }

    fn retention_path(&self) -> Option<PathBuf> {
        self.cq_root
            .as_ref()
            .map(|root| root.join("retention.json"))
    }

    fn persist_retention(&self) {
        let Some(path) = self.retention_path() else {
            return;
        };
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(name, topic)| (name.clone(), Arc::clone(topic)))
            .collect();
        let mut entries = Vec::new();
        for (name, topic) in topics {
            let topic = topic.read().unwrap();
            for (queue_id, queue) in topic.queues.iter().enumerate() {
                let base = queue.read().unwrap().base_offset;
                entries.push((name.clone(), queue_id as i32, base));
            }
        }
        if let Ok(payload) = serde_json::to_vec(&entries) {
            let _ = std::fs::write(path, payload);
        }
    }

    fn schedule_recalled_path(&self) -> Option<PathBuf> {
        self.cq_root
            .as_ref()
            .map(|root| root.join("schedule_recalled.json"))
    }

    fn persist_schedule_recalled(&self) {
        let Some(path) = self.schedule_recalled_path() else {
            return;
        };
        let ids: Vec<String> = self
            .schedule_recalled
            .read()
            .unwrap()
            .iter()
            .cloned()
            .collect();
        if let Ok(payload) = serde_json::to_vec(&ids) {
            let _ = std::fs::write(path, payload);
        }
    }

    fn load_schedule_recalled(&self) {
        let Some(path) = self.schedule_recalled_path() else {
            return;
        };
        let Ok(text) = std::fs::read(&path) else {
            return;
        };
        let Ok(ids) = serde_json::from_slice::<Vec<String>>(&text) else {
            return;
        };
        self.schedule_recalled.write().unwrap().extend(ids);
    }

    fn load_retention(&self) {
        let Some(path) = self.retention_path() else {
            return;
        };
        let Ok(text) = std::fs::read(&path) else {
            return;
        };
        let Ok(entries) = serde_json::from_slice::<Vec<(String, i32, i64)>>(&text) else {
            return;
        };
        for (topic, queue_id, base) in entries {
            if let Some(topic_lock) = self.topics.read().unwrap().get(&topic).cloned() {
                let topic_guard = topic_lock.read().unwrap();
                let Some(queue_lock) = topic_guard.queues.get(queue_id as usize) else {
                    continue;
                };
                let mut updated = Vec::new();
                {
                    let mut queue = queue_lock.write().unwrap();
                    let old_base = queue.base_offset;
                    queue.base_offset = base;
                    if base > old_base {
                        let delta = base - old_base;
                        for msg in &mut queue.messages {
                            msg.queue_offset += delta;
                            updated.push((msg.msg_id.clone(), msg.queue_offset));
                        }
                    }
                }
                if !updated.is_empty() {
                    let mut indexes = self.message_indexes.write();
                    for (msg_id, offset) in updated {
                        indexes
                            .by_id
                            .insert(msg_id, (topic.clone(), queue_id, offset));
                    }
                }
            }
        }
    }

    pub fn retained_dropped(&self) -> u64 {
        self.retained_dropped.load(Ordering::Relaxed)
    }

    /// First commitlog offset referenced by a queue's CQ (lazy trimming).
    fn first_cq_physical(&self, topic: &str, queue_id: i32) -> Option<u64> {
        let key = (topic.to_string(), queue_id);
        if let Some(handle) = self.cq.read().unwrap().get(&key) {
            let mut cq = handle.lock().unwrap();
            let entries = cq.read(0, 1).ok()?;
            return entries
                .first()
                .map(|entry| entry.commitlog_offset.max(0) as u64);
        }
        let path = self.cq_path(topic, queue_id)?;
        let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
        let mut cq =
            ConsumeQueue::open_with_segment_naming(&path, segment, self.cq_byte_offset_names)
                .ok()?;
        let entries = cq.read(0, 1).ok()?;
        entries
            .first()
            .map(|entry| entry.commitlog_offset.max(0) as u64)
    }

    pub fn trim_commitlogs(&self) -> u64 {
        let shards = self.logs.len();
        if shards == 0 {
            return 0;
        }
        let mut mins = vec![u64::MAX; shards];
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(name, topic)| (name.clone(), Arc::clone(topic)))
            .collect();
        for (name, topic) in topics {
            let topic = topic.read().unwrap();
            for (queue_id, queue) in topic.queues.iter().enumerate() {
                let physical = if self.lazy {
                    // Lazy mode has no in-memory messages; the CQ head still
                    // points at the oldest record that must be kept.
                    self.first_cq_physical(&name, queue_id as i32)
                } else {
                    let queue = queue.read().unwrap();
                    queue.messages.first().map(|msg| msg.physical_offset as u64)
                };
                if let Some(physical) = physical.filter(|offset| *offset > 0) {
                    let shard = (queue_id as i32).rem_euclid(shards as i32) as usize;
                    mins[shard] = mins[shard].min(physical);
                }
            }
        }
        let mut freed = 0u64;
        for (shard, cutoff) in mins.into_iter().enumerate() {
            if cutoff == u64::MAX {
                continue;
            }
            let mut log = self.logs[shard].lock().unwrap();
            match log.trim_prefix(cutoff) {
                Ok(bytes) => freed += bytes,
                Err(err) => tracing::warn!(shard, %err, "commitlog trim failed"),
            }
        }
        freed
    }

    /// 4.9.8-style fail-stop: mark the store aborted so later writes fail and
    /// leave an `abort.json` marker for the next startup.
    pub fn abort(&self, reason: &str) {
        *self.abort_reason.write().unwrap() = Some(reason.to_string());
        self.aborted.store(true, Ordering::Relaxed);
        let payload = serde_json::json!({
            "reason": reason,
            "at": mq_common::now_ms(),
        });
        if !self.root.as_os_str().is_empty() {
            let _ = std::fs::write(self.root.join("abort.json"), payload.to_string());
        }
        tracing::error!(reason, "store aborted");
    }

    /// Whether this instance skipped the commitlog replay via `snapshot.bin`.
    pub fn restored_from_snapshot(&self) -> bool {
        self.snapshot_restored.load(Ordering::Relaxed)
    }

    pub fn aborted(&self) -> bool {
        self.aborted.load(Ordering::Relaxed)
    }

    pub fn abort_reason(&self) -> Option<String> {
        self.abort_reason.read().unwrap().clone()
    }

    /// Remove the abort marker and allow writes again (operator recovery).
    pub fn clear_abort(&self) {
        self.aborted.store(false, Ordering::Relaxed);
        *self.abort_reason.write().unwrap() = None;
        let _ = std::fs::remove_file(self.root.join("abort.json"));
    }

    /// Persist a lightweight checkpoint (counts, not a full snapshot). It is
    /// written on graceful shutdown and lets the next start report how much
    /// replay is expected.
    pub fn checkpoint(&self) -> Result<()> {
        self.write_snapshot()?;
        let payload = serde_json::json!({
            "messages": self.append_count.load(Ordering::Relaxed),
            "commitlog_bytes": self.commitlog_bytes(),
            "topics": self.topic_names().len(),
            "updated_at": mq_common::now_ms(),
        });
        if !self.root.as_os_str().is_empty() {
            std::fs::write(self.root.join("checkpoint.json"), payload.to_string())?;
        }
        Ok(())
    }

    fn snapshot_path(&self) -> Option<PathBuf> {
        self.cq_root.as_ref().map(|root| root.join("snapshot.bin"))
    }

    /// Persist every in-memory message so the next start can skip the commitlog
    /// replay (G4 fast start). The snapshot is only accepted when the commitlog
    /// byte count still matches the checkpoint.
    fn write_snapshot(&self) -> Result<()> {
        let Some(path) = self.snapshot_path() else {
            return Ok(());
        };
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(name, topic)| (name.clone(), Arc::clone(topic)))
            .collect();
        let mut payloads: Vec<Vec<u8>> = Vec::new();
        for (_, topic) in topics {
            let topic = topic.read().unwrap();
            for queue in &topic.queues {
                for msg in &queue.read().unwrap().messages {
                    payloads.push(msg.encode());
                }
            }
        }
        let mut out = Vec::new();
        out.extend_from_slice(b"MQSN1");
        out.extend_from_slice(&(payloads.len() as u32).to_be_bytes());
        for payload in payloads {
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(&payload);
        }
        std::fs::write(path, out)?;
        Ok(())
    }

    /// Directory that holds this shard's commit log segments.
    ///
    /// 4.9.8 keeps a single `<root>/commitlog/` directory whose segment names are
    /// physical offsets; mq-rust shards into `commitlog-<i>`.
    fn commitlog_dir(
        root: &std::path::Path,
        shard: usize,
        shards: usize,
        format: mq_store::RecordFormat,
    ) -> std::path::PathBuf {
        if shards == 1 && format == mq_store::RecordFormat::RocketMq {
            let legacy = root.join("commitlog");
            if legacy.is_dir() {
                return legacy;
            }
        }
        root.join(format!("commitlog-{shard}"))
    }

    /// Count valid 20-byte CQ entries, stopping at the first zero-filled slot.
    ///
    /// RocketMQ preallocates each CQ segment to 300,000 entries (6 MB), so the file
    /// size is not the message count; mq-rust's own segments are exact-sized and
    /// simply run to EOF.
    fn cq_valid_entries(queue_dir: &std::path::Path) -> i64 {
        let Ok(entries) = std::fs::read_dir(queue_dir) else {
            return 0;
        };
        let mut files: Vec<std::path::PathBuf> = entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_file())
            .collect();
        files.sort();
        let mut total = 0i64;
        for file in files {
            let Ok(data) = std::fs::read(&file) else {
                continue;
            };
            let slots = data.len() / 20;
            let mut count = 0usize;
            for chunk in data.as_chunks::<20>().0 {
                let offset = i64::from_be_bytes(chunk[0..8].try_into().unwrap());
                let size = i32::from_be_bytes(chunk[8..12].try_into().unwrap());
                if offset == 0 && size == 0 {
                    break;
                }
                count += 1;
            }
            total += count as i64;
            if count < slots {
                break;
            }
        }
        total
    }

    /// Build the topic/queue table from the ConsumeQueue directory tree without
    /// decoding any commitlog message.
    fn load_lazy_queues(&self) -> Result<bool> {
        let Some(root) = &self.cq_root else {
            return Ok(false);
        };
        // 4.9.8 stores CQ under `consumequeue/`; mq-rust uses `cq/`.
        let cq_root = if root.join("cq").is_dir() {
            root.join("cq")
        } else {
            root.join("consumequeue")
        };
        let Ok(entries) = std::fs::read_dir(&cq_root) else {
            // No CQ directory means an empty store; still a successful lazy open.
            return Ok(true);
        };
        for topic_entry in entries.flatten() {
            let path = topic_entry.path();
            if !path.is_dir() {
                continue;
            }
            let topic = topic_entry.file_name().to_string_lossy().to_string();
            let mut queues = Vec::with_capacity(self.queue_nums.max(0) as usize);
            for queue_id in 0..self.queue_nums {
                let queue_dir = path.join(queue_id.to_string());
                // A CQ entry is 20 bytes (i64 offset + i32 size + i64 tag hash);
                // deriving the length from file sizes avoids opening and
                // scanning every segment during a lazy start.
                let len = Self::cq_valid_entries(&queue_dir);
                let base = self.lazy_base_offset(&topic, queue_id);
                queues.push(RwLock::new(QueueState {
                    messages: Vec::new(),
                    base_offset: base,
                    len,
                }));
            }
            self.topics
                .write()
                .unwrap()
                .insert(topic, Arc::new(RwLock::new(TopicState { queues })));
        }
        tracing::info!(
            topics = self.topic_names().len(),
            "lazy startup: queues seeded from CQ"
        );
        Ok(true)
    }

    fn lazy_base_offset(&self, topic: &str, queue_id: i32) -> i64 {
        let Some(root) = &self.cq_root else {
            return 0;
        };
        let Ok(bytes) = std::fs::read(root.join("retention.json")) else {
            return 0;
        };
        let Ok(entries) = serde_json::from_slice::<Vec<(String, i32, i64)>>(&bytes) else {
            return 0;
        };
        entries
            .into_iter()
            .find(|(name, queue, _)| name == topic && *queue == queue_id)
            .map(|(_, _, base)| base)
            .unwrap_or(0)
    }

    fn load_snapshot_if_current(&self) -> bool {
        let Some(path) = self.snapshot_path() else {
            return false;
        };
        let Ok(bytes) = std::fs::read(&path) else {
            return false;
        };
        // The snapshot is stale once the commitlog grew past the checkpoint.
        let Some(checkpoint) = self
            .cq_root
            .as_ref()
            .map(|root| root.join("checkpoint.json"))
            .and_then(|path| std::fs::read(path).ok())
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        else {
            return false;
        };
        let expected = checkpoint
            .get("commitlog_bytes")
            .and_then(|value| value.as_u64())
            .unwrap_or(u64::MAX);
        if expected != self.commitlog_bytes() {
            return false;
        }
        if bytes.len() < 9 || &bytes[..5] != b"MQSN1" {
            return false;
        }
        let count = u32::from_be_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]) as usize;
        let mut at = 9usize;
        let mut loaded = 0usize;
        while loaded < count {
            if at + 4 > bytes.len() {
                return false;
            }
            let len = u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
                as usize;
            at += 4;
            if at + len > bytes.len() {
                return false;
            }
            let payload = &bytes[at..at + len];
            at += len;
            let Ok((msg, _)) = StoredMessage::decode(payload) else {
                return false;
            };
            if self.append_restored(msg).is_err() {
                return false;
            }
            loaded += 1;
        }
        tracing::info!(loaded, "broker store restored from snapshot");
        self.snapshot_restored.store(true, Ordering::Relaxed);
        true
    }

    fn load_abort_marker(&self) {
        if self.root.as_os_str().is_empty() {
            return;
        }
        let path = self.root.join("abort.json");
        let Ok(text) = std::fs::read(&path) else {
            return;
        };
        let reason = serde_json::from_slice::<serde_json::Value>(&text)
            .ok()
            .and_then(|json| {
                json.get("reason")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "previous abort".to_string());
        tracing::error!(%reason, "store was aborted previously; writes are blocked");
        *self.abort_reason.write().unwrap() = Some(reason);
        self.aborted.store(true, Ordering::Relaxed);
    }

    pub fn commitlog_bytes(&self) -> u64 {
        self.logs
            .iter()
            .map(|log| log.lock().unwrap().disk_bytes())
            .sum()
    }

    /// Per-topic (name, messages, body bytes).
    pub fn topic_stats(&self) -> Vec<(String, usize, u64)> {
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        topics
            .into_iter()
            .map(|(name, topic)| {
                let topic = topic.read().unwrap();
                let mut messages = 0usize;
                let mut bytes = 0u64;
                for (queue_id, queue) in topic.queues.iter().enumerate() {
                    let queue = queue.read().unwrap();
                    messages += queue.len.max(0) as usize;
                    bytes += if self.lazy {
                        // No payloads in lazy mode; use the on-demand index when
                        // it has been built, otherwise the byte count is unknown.
                        self.time_index
                            .read()
                            .get(&(name.clone(), queue_id as i32))
                            .map(|entries| entries.iter().map(|(_, _, size)| *size as u64).sum())
                            .unwrap_or(0)
                    } else {
                        queue
                            .messages
                            .iter()
                            .map(|m| m.body.len() as u64)
                            .sum::<u64>()
                    };
                }
                (name, messages, bytes)
            })
            .collect()
    }

    /// (topics, queues, messages, body_bytes)
    pub fn stats(&self) -> (usize, usize, usize, u64) {
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        let mut queues = 0usize;
        let mut messages = 0usize;
        let mut bytes = 0u64;
        for topic in topics {
            let topic = topic.read().unwrap();
            queues += topic.queues.len();
            for queue in &topic.queues {
                let queue = queue.read().unwrap();
                messages += queue.messages.len();
                bytes += queue
                    .messages
                    .iter()
                    .map(|m| m.body.len() as u64)
                    .sum::<u64>();
            }
        }
        (self.topics.read().unwrap().len(), queues, messages, bytes)
    }

    fn repair_cq(&self) -> Result<()> {
        let Some(root) = &self.cq_root else {
            return Ok(());
        };
        // Drop cached CQ handles first: a rewrite/truncate must not race with
        // an open mmap/file handle for the same segment.
        self.cq.write().unwrap().clear();
        let topics: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (topic, state) in topics {
            let state = state.read().unwrap();
            let topic_dir = topic.replace(['/', '\\', ':'], "_");
            for (queue_id, queue) in state.queues.iter().enumerate() {
                let messages = queue.read().unwrap().messages.clone();
                if messages.is_empty() {
                    continue;
                }
                let path = root
                    .join("cq")
                    .join(&*topic_dir)
                    .join(queue_id.to_string())
                    .join("00000000000000000000");
                let mut cq = ConsumeQueue::open_with_segment_naming(
                    &path,
                    self.cq_segment_entries.load(Ordering::Relaxed),
                    self.cq_byte_offset_names,
                )?;
                if cq.len() as usize == messages.len() {
                    continue;
                }
                tracing::warn!(
                    topic = %topic,
                    queue_id,
                    cq_entries = cq.len(),
                    messages = messages.len(),
                    "repair consume queue"
                );
                cq.truncate()?;
                for msg in messages {
                    let entry = CqEntry {
                        commitlog_offset: msg.physical_offset,
                        msg_size: msg.encode().len() as i32,
                        tag_hash: 0,
                    };
                    cq.append(entry)?;
                }
            }
        }
        Ok(())
    }

    pub fn compact_metadata(&self) -> Result<()> {
        if let Some(log) = &self.index_log {
            let mut log = log.lock().unwrap();
            log.truncate()?;
            let entries: Vec<_> = self
                .message_indexes
                .read()
                .by_id
                .iter()
                .map(|(id, (topic, queue, offset))| (id.clone(), topic.clone(), *queue, *offset))
                .collect();
            for entry in entries {
                if let Ok(payload) = serde_json::to_vec(&entry) {
                    log.append(&payload)?;
                }
            }
        }
        if let Some(log) = &self.offset_log {
            let mut log = log.lock().unwrap();
            log.truncate()?;
            let entries: Vec<_> = self
                .offsets
                .read()
                .unwrap()
                .iter()
                .map(|(key, offset)| (key.group.clone(), key.topic.clone(), key.queue_id, *offset))
                .collect();
            for entry in entries {
                if let Ok(payload) = serde_json::to_vec(&entry) {
                    log.append(&payload)?;
                }
            }
        }
        Ok(())
    }

    pub fn append(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.append_internal(msg, true)
    }

    /// Persist a batch in one writer job, then register each message.
    pub fn append_batch(&self, msgs: Vec<StoredMessage>) -> Result<Vec<StoredMessage>> {
        if msgs.is_empty() {
            return Ok(Vec::new());
        }
        let started = Instant::now();
        let (persisted, encoded_lens) = if let Some(writer) = &self.writer {
            let (result, lens) = writer.submit_batch(msgs)?;
            if self.sync_flush() {
                writer.sync()?;
            }
            (result, Some(lens))
        } else {
            let shard = msgs[0].queue_id.rem_euclid(self.shards as i32) as usize;
            let mut out = Vec::with_capacity(msgs.len());
            let mut lens = Vec::with_capacity(msgs.len());
            if let Some(log) = self.logs.get(shard) {
                let mut log = log.lock().unwrap();
                let mut cursor = log.len();
                let payloads: Vec<Vec<u8>> = msgs
                    .iter()
                    .map(|msg| {
                        let payload = msg.encode_at(cursor as i64);
                        cursor += (mq_store::RECORD_HEADER_LEN + payload.len()) as u64;
                        payload
                    })
                    .collect();
                lens.extend(payloads.iter().map(|payload| payload.len()));
                let offsets = log.append_batch(&payloads)?;
                if self.sync_flush() {
                    log.sync()?;
                }
                for (mut msg, offset) in msgs.into_iter().zip(offsets) {
                    msg.physical_offset = offset.physical_offset as i64;
                    out.push(msg);
                }
            }
            (out, Some(lens))
        };
        let persist_us = started.elapsed().as_micros() as u64;
        let register_started = Instant::now();
        let mut out = Vec::with_capacity(persisted.len());
        let mut topic_cache: HashMap<String, Arc<RwLock<TopicState>>> = HashMap::new();
        for (index, msg) in persisted.into_iter().enumerate() {
            let len = encoded_lens
                .as_ref()
                .and_then(|lens| lens.get(index).copied())
                .unwrap_or_else(|| msg.encode().len());
            let physical = msg.physical_offset;
            let topic_lock = if let Some(topic) = topic_cache.get(&msg.topic) {
                Some(Arc::clone(topic))
            } else {
                let topic = self.topics.read().unwrap().get(&msg.topic).cloned();
                let topic = match topic {
                    Some(topic) => topic,
                    None => {
                        let mut topics = self.topics.write().unwrap();
                        Arc::clone(topics.entry(msg.topic.clone()).or_insert_with(|| {
                            Arc::new(RwLock::new(TopicState {
                                queues: (0..self.queue_nums)
                                    .map(|_| {
                                        RwLock::new(QueueState {
                                            messages: Vec::new(),
                                            base_offset: 0,
                                            len: 0,
                                        })
                                    })
                                    .collect(),
                            }))
                        }))
                    }
                };
                topic_cache.insert(msg.topic.clone(), Arc::clone(&topic));
                Some(topic)
            };
            out.push(self.register_message(
                msg,
                Some(physical),
                true,
                len,
                true,
                topic_lock,
                false,
                false,
            )?);
        }
        let register_us = register_started.elapsed().as_micros() as u64;
        let dedup_started = Instant::now();
        let mut dedup_groups: DedupGroups = HashMap::new();
        for msg in &out {
            dedup_groups
                .entry(dedup_shard(&msg.topic, &msg.msg_id))
                .or_default()
                .push((
                    (msg.topic.clone(), msg.msg_id.clone()),
                    (msg.queue_id, msg.queue_offset),
                ));
        }
        for (shard, entries) in dedup_groups {
            let mut dedup = self.dedup[shard].lock().unwrap();
            for (key, value) in entries {
                dedup.insert(key, value);
            }
        }
        let dedup_us = dedup_started.elapsed().as_micros() as u64;
        let index_started = Instant::now();
        let maps_started = Instant::now();
        {
            let lock_started = Instant::now();
            let mut indexes = self.message_indexes.write();
            INDEX_MAP_LOCK_US.fetch_add(
                lock_started.elapsed().as_micros() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            if indexes.by_id.capacity().saturating_sub(indexes.by_id.len()) < out.len() {
                indexes.by_id.reserve(out.len().saturating_mul(2));
            }
            if indexes
                .by_physical
                .capacity()
                .saturating_sub(indexes.by_physical.len())
                < out.len()
            {
                indexes.by_physical.reserve(out.len().saturating_mul(2));
            }
            use std::sync::atomic::Ordering;
            for msg in &out {
                let started = Instant::now();
                indexes.by_id.insert(
                    msg.msg_id.clone(),
                    (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                );
                INDEX_MSG_MAP_US.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                let started = Instant::now();
                indexes.by_physical.insert(
                    msg.physical_offset,
                    (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                );
                INDEX_PHYSICAL_MAP_US
                    .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            }
        }
        let maps_us = maps_started.elapsed().as_micros() as u64;
        let index_log_started = Instant::now();
        let payloads: Vec<Vec<u8>> = if self.index_log_enabled {
            out.iter()
                .filter_map(|msg| {
                    serde_json::to_vec(&(
                        msg.msg_id.clone(),
                        msg.topic.clone(),
                        msg.queue_id,
                        msg.queue_offset,
                    ))
                    .ok()
                })
                .collect()
        } else {
            Vec::new()
        };
        if !payloads.is_empty() {
            if let Some(tx) = &self.index_log_tx {
                INDEX_LOG_PENDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let _ = tx.send(payloads);
            } else if let Some(log) = self.index_log.as_ref() {
                let mut log = log.lock().unwrap();
                let _ = log.append_batch(&payloads);
            }
        }
        let index_log_us = index_log_started.elapsed().as_micros() as u64;
        let index_file_started = Instant::now();
        if let Some(index) = &self.index_file {
            let mut entries = Vec::new();
            for msg in &out {
                if msg.topic.starts_with('%') || msg.topic.starts_with("RMQ_SYS_") {
                    continue;
                }
                let timestamp = if msg.born_timestamp > 0 {
                    msg.born_timestamp
                } else {
                    mq_common::now_ms()
                };
                for key in index_keys(msg) {
                    entries.push((
                        format!("{}#{}", msg.topic, key),
                        msg.physical_offset,
                        timestamp,
                    ));
                }
            }
            if !entries.is_empty() {
                let mut index = index.lock().unwrap();
                let _ = index.put_many(&entries);
            }
        }
        let index_file_us = index_file_started.elapsed().as_micros() as u64;
        record_index_breakdown(maps_us, index_log_us, index_file_us);
        let index_us = index_started.elapsed().as_micros() as u64;
        let cq_started = Instant::now();
        self.append_cq_batch(&out, encoded_lens.as_ref());
        let cq_us = cq_started.elapsed().as_micros() as u64;
        record_apply_phases(persist_us, register_us, dedup_us, index_us, cq_us);
        Ok(out)
    }

    /// Startup restore path: populate queues and indexes but skip the
    /// per-message ConsumeQueue append. CQ files were written by the original
    /// appends; `repair_cq` rewrites them only if the lengths disagree, which
    /// removes one open+flush per replayed message.
    pub fn append_restored(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.register_message(msg, None, false, 0, true, None, true, true)
    }

    fn append_internal(&self, mut msg: StoredMessage, persist: bool) -> Result<StoredMessage> {
        if self.aborted.load(Ordering::Relaxed) {
            return Err(MqError::Store(format!(
                "store is aborted: {}",
                self.abort_reason
                    .read()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| "unknown".to_string())
            )));
        }
        let shard = dedup_shard(&msg.topic, &msg.msg_id);
        let dedup_hit = {
            let dedup = self.dedup[shard].lock().unwrap();
            dedup.get(&(msg.topic.clone(), msg.msg_id.clone())).copied()
        };
        if let Some((queue_id, queue_offset)) = dedup_hit {
            let topic_lock = self.topics.read().unwrap().get(&msg.topic).cloned();
            if let Some(topic) = topic_lock {
                let topic = topic.read().unwrap();
                if let Some(existing) = topic.queues.get(queue_id as usize).and_then(|queue| {
                    queue
                        .read()
                        .unwrap()
                        .messages
                        .get(queue_offset as usize)
                        .cloned()
                }) {
                    return Ok(existing);
                }
            }
        }
        let mut persisted_offset = None;
        let mut encoded_len = 0usize;
        if persist {
            if let Some(writer) = &self.writer {
                msg = writer.submit(msg)?;
                if self.sync_flush() {
                    writer.sync()?;
                }
                persisted_offset = Some(msg.physical_offset);
            } else {
                let shard = msg.queue_id.rem_euclid(self.shards as i32) as usize;
                if let Some(log) = self.logs.get(shard) {
                    let mut log = log.lock().unwrap();
                    msg.physical_offset = log.len() as i64;
                    let offset = ENCODE_BUF.with(|buffer| {
                        let mut buffer = buffer.borrow_mut();
                        msg.encode_into(&mut buffer);
                        encoded_len = buffer.len();
                        log.append(&buffer)
                    })?;
                    if self.sync_flush() {
                        log.sync()?;
                    }
                    msg.physical_offset = offset.physical_offset as i64;
                    persisted_offset = Some(msg.physical_offset);
                    self.append_count.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        self.register_message(
            msg,
            persisted_offset,
            persist,
            encoded_len,
            false,
            None,
            true,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_message(
        &self,
        mut msg: StoredMessage,
        persisted_offset: Option<i64>,
        persist: bool,
        encoded_len: usize,
        defer_cq: bool,
        cached_topic: Option<Arc<RwLock<TopicState>>>,
        record_dedup: bool,
        record_indexes: bool,
    ) -> Result<StoredMessage> {
        let shard = dedup_shard(&msg.topic, &msg.msg_id);
        let topic_lock = cached_topic.unwrap_or_else(|| {
            let existing = self.topics.read().unwrap().get(&msg.topic).cloned();
            match existing {
                Some(topic) => topic,
                None => {
                    let mut topics = self.topics.write().unwrap();
                    Arc::clone(topics.entry(msg.topic.clone()).or_insert_with(|| {
                        Arc::new(RwLock::new(TopicState {
                            queues: (0..self.queue_nums)
                                .map(|_| {
                                    RwLock::new(QueueState {
                                        messages: Vec::new(),
                                        base_offset: 0,
                                        len: 0,
                                    })
                                })
                                .collect(),
                        }))
                    }))
                }
            }
        });
        let topic = topic_lock.read().unwrap();
        if msg.queue_id < 0 || msg.queue_id >= topic.queues.len() as i32 {
            return Err(MqError::Invalid(format!(
                "queue id {} out of range for topic {}",
                msg.queue_id, msg.topic
            )));
        }
        let mut queue = topic.queues[msg.queue_id as usize].write().unwrap();
        msg.queue_offset = queue.base_offset + queue.len;
        if let Some(offset) = persisted_offset {
            msg.physical_offset = offset;
        } else if persist {
            msg.physical_offset = self.next_physical.fetch_add(1, Ordering::Relaxed);
        }
        queue.messages.push(msg.clone());
        queue.len += 1;
        drop(queue);
        drop(topic);
        // CQ append takes the CQ map + per-queue CQ locks; keep it outside the
        // queue write lock so appends to different queues stop serialising
        // behind it.
        if !defer_cq {
            self.append_cq(&msg, encoded_len);
        }
        if record_dedup {
            self.dedup[shard].lock().unwrap().insert(
                (msg.topic.clone(), msg.msg_id.clone()),
                (msg.queue_id, msg.queue_offset),
            );
        }
        if record_indexes {
            let mut indexes = self.message_indexes.write();
            indexes.by_id.insert(
                msg.msg_id.clone(),
                (msg.topic.clone(), msg.queue_id, msg.queue_offset),
            );
            indexes.by_physical.insert(
                msg.physical_offset,
                (msg.topic.clone(), msg.queue_id, msg.queue_offset),
            );
        }
        if record_indexes
            && persist
            && !msg.topic.starts_with('%')
            && !msg.topic.starts_with("RMQ_SYS_")
        {
            if let Some(index) = &self.index_file {
                let timestamp = if msg.born_timestamp > 0 {
                    msg.born_timestamp
                } else {
                    mq_common::now_ms()
                };
                let mut index = index.lock().unwrap();
                let mut key = String::with_capacity(msg.topic.len() + msg.msg_id.len() + 1);
                let mut failed = false;
                for_each_index_key(&msg, |suffix| {
                    if failed {
                        return;
                    }
                    key.clear();
                    key.push_str(&msg.topic);
                    key.push('#');
                    key.push_str(suffix);
                    if let Err(err) = index.put(&key, msg.physical_offset, timestamp) {
                        tracing::warn!(error = %err, "append index file failed");
                        failed = true;
                    }
                });
            }
        }
        if record_indexes {
            if let Some(log) = self.index_log.as_ref().filter(|_| self.index_log_enabled) {
                if let Ok(payload) = serde_json::to_vec(&(
                    msg.msg_id.clone(),
                    msg.topic.clone(),
                    msg.queue_id,
                    msg.queue_offset,
                )) {
                    let mut log = log.lock().unwrap();
                    let _ = log.append(&payload);
                }
            }
        }
        if self.replica_active.load(Ordering::Relaxed) {
            let replica_payload = msg.encode();
            self.broadcast_replica(&replica_payload);
        }
        if persist && self.sync_replicate.load(Ordering::Relaxed) {
            let deadline = Instant::now()
                + Duration::from_millis(self.replica_timeout_ms.load(Ordering::Relaxed));
            let quorum = self.replica_quorum.load(Ordering::Relaxed).max(1);
            let target = msg.physical_offset;
            while self.acked_replicas(target) < quorum {
                if Instant::now() >= deadline {
                    return Err(MqError::Store("replica ack timeout".into()));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.notify.notify_waiters();
        Ok(msg)
    }

    /// Build the id→(topic, queue, offset) map on first use in lazy mode. The
    /// index log is one record per message, so the first lookup pays a scan and
    /// later lookups reuse the map.
    fn ensure_lazy_id_index(&self) {
        if !self.lazy || !self.message_indexes.read().by_id.is_empty() {
            return;
        }
        // Decode the commitlog once to map physical offset -> msg id, then walk
        // the CQ to turn each entry's physical offset into a queue offset. CQ
        // entries are the source of truth after retention trimming.
        let mut by_physical: std::collections::HashMap<u64, (String, i64, i64)> =
            std::collections::HashMap::new();
        for shard_id in 0..self.logs.len() {
            let path = self.root.join(format!("commitlog-{shard_id}"));
            let Ok(mut log) = CommitLog::open_dir(path, 128 * 1024 * 1024) else {
                continue;
            };
            let Ok(payloads) = log.scan() else {
                continue;
            };
            for payload in payloads {
                if let Ok((msg, _)) = StoredMessage::decode(&payload) {
                    by_physical.insert(
                        msg.physical_offset as u64,
                        (
                            msg.msg_id.clone(),
                            msg.store_timestamp,
                            msg.body.len() as i64,
                        ),
                    );
                }
            }
        }
        let mut indexes = self.message_indexes.write();
        let index = &mut indexes.by_id;
        for name in self.topic_names() {
            let Some(topic_lock) = self.topics.read().unwrap().get(&name).cloned() else {
                continue;
            };
            let topic = topic_lock.read().unwrap();
            for (queue_id, queue) in topic.queues.iter().enumerate() {
                let queue = queue.read().unwrap();
                let Some(path) = self.cq_path(&name, queue_id as i32) else {
                    continue;
                };
                let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
                let Ok(mut cq) = ConsumeQueue::open_with_segment_naming(
                    &path,
                    segment,
                    self.cq_byte_offset_names,
                ) else {
                    continue;
                };
                let total = cq.len() as usize;
                let mut read = 0usize;
                while read < total {
                    let Ok(entries) = cq.read(read as u64, 1000) else {
                        break;
                    };
                    if entries.is_empty() {
                        break;
                    }
                    for entry in &entries {
                        if let Some((msg_id, timestamp, body_len)) =
                            by_physical.get(&(entry.commitlog_offset.max(0) as u64))
                        {
                            let position = queue.base_offset + read as i64;
                            index.insert(msg_id.clone(), (name.clone(), queue_id as i32, position));
                            self.time_index
                                .write()
                                .entry((name.clone(), queue_id as i32))
                                .or_default()
                                .push((position, *timestamp, *body_len));
                        }
                        read += 1;
                    }
                }
            }
        }
        tracing::info!(entries = index.len(), "lazy id index built on demand");
    }

    pub fn message_by_id(&self, msg_id: &str) -> Option<StoredMessage> {
        self.ensure_lazy_id_index();
        let started = Instant::now();
        let (topic, queue_id, queue_offset) =
            self.message_indexes.read().by_id.get(msg_id).cloned()?;
        if self.lazy {
            let (messages, _, _) = self.read(&topic, queue_id, queue_offset, 1).ok()?;
            return messages.into_iter().next();
        }
        record_msg_index_query(started.elapsed().as_micros() as u64);
        let topic = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic = topic.read().unwrap();
        let queue = topic.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)
            .cloned()
    }

    pub fn message_meta_by_id(&self, msg_id: &str) -> Option<MessageMeta> {
        let (topic, queue_id, queue_offset) =
            self.message_indexes.read().by_id.get(msg_id).cloned()?;
        let topic_lock = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic_lock = topic_lock.read().unwrap();
        let queue = topic_lock.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        let message = queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)?;
        Some(MessageMeta {
            msg_id: message.msg_id.clone(),
            topic: message.topic.clone(),
            queue_id: message.queue_id,
            queue_offset: message.queue_offset,
            physical_offset: message.physical_offset,
        })
    }

    pub fn index_last_update(&self) -> (i64, i64) {
        self.index_file
            .as_ref()
            .map(|index| index.lock().unwrap().last_update())
            .unwrap_or((0, 0))
    }

    pub fn query_by_key(&self, topic: &str, key: &str, max: usize) -> Result<Vec<StoredMessage>> {
        if self.lazy {
            return self.lazy_scan_messages(Some(topic), max, |msg| {
                Self::stored_properties(&msg.properties)
                    .iter()
                    .any(|(name, value)| {
                        name == "KEYS" && value.split([' ', ',']).any(|item| item == key)
                    })
            });
        }
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().unwrap().get(&format!("{topic}#{key}"), max)?;
            record_index_query(started.elapsed().as_micros() as u64);
            hits
        };
        let mut out = Vec::new();
        for hit in hits {
            let Some(msg) = self.message_by_physical(hit.phy_offset) else {
                continue;
            };
            if msg.topic == topic && index_keys(&msg).iter().any(|candidate| candidate == key) {
                out.push(msg);
            }
        }
        Ok(out)
    }

    pub fn query_by_time(
        &self,
        from_ms: i64,
        to_ms: i64,
        max: usize,
    ) -> Result<Vec<StoredMessage>> {
        if self.lazy {
            return self.lazy_scan_messages(None, max, |msg| {
                msg.store_timestamp >= from_ms && msg.store_timestamp <= to_ms
            });
        }
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().unwrap().query_by_time(from_ms, to_ms, max)?;
            record_index_query(started.elapsed().as_micros() as u64);
            hits
        };
        Ok(hits
            .into_iter()
            .filter_map(|hit| self.message_by_physical(hit.phy_offset))
            .collect())
    }

    fn stored_properties(properties: &str) -> Vec<(String, String)> {
        properties
            .split('\u{2}')
            .filter(|pair| !pair.is_empty())
            .filter_map(|pair| {
                pair.split_once('\u{1}')
                    .map(|(key, value)| (key.to_string(), value.to_string()))
            })
            .collect()
    }

    /// Lazy startup skips the id/time index, so queries scan the CQ entries on
    /// demand instead of consulting an index that was never built.
    fn lazy_scan_messages<F>(
        &self,
        topic: Option<&str>,
        max: usize,
        mut keep: F,
    ) -> Result<Vec<StoredMessage>>
    where
        F: FnMut(&StoredMessage) -> bool,
    {
        let names = match topic {
            Some(name) => vec![name.to_string()],
            None => self.topic_names(),
        };
        let mut out = Vec::new();
        for name in names {
            let queues = self
                .topics
                .read()
                .unwrap()
                .get(&name)
                .cloned()
                .map(|topic| topic.read().unwrap().queues.len() as i32)
                .unwrap_or(0);
            for queue in 0..queues {
                let end = self.max_offset(&name, queue);
                let mut offset = 0i64;
                while offset < end && out.len() < max {
                    let (messages, next, _) = self.read(&name, queue, offset, 64)?;
                    if messages.is_empty() {
                        break;
                    }
                    for message in messages {
                        if keep(&message) {
                            out.push(message);
                            if out.len() >= max {
                                return Ok(out);
                            }
                        }
                    }
                    if next <= offset {
                        offset += 64;
                    } else {
                        offset = next;
                    }
                }
            }
        }
        Ok(out)
    }

    fn message_by_physical(&self, physical_offset: i64) -> Option<StoredMessage> {
        if self.lazy {
            // No physical index in lazy mode: scan the CQ tables for the entry
            // that points at this commitlog offset, then read it on demand.
            let target = physical_offset.max(0) as u64;
            for name in self.topic_names() {
                let Some(topic_lock) = self.topics.read().unwrap().get(&name).cloned() else {
                    continue;
                };
                let topic = topic_lock.read().unwrap();
                for (queue_id, queue_lock) in topic.queues.iter().enumerate() {
                    let Some(path) = self.cq_path(&name, queue_id as i32) else {
                        continue;
                    };
                    let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
                    let Ok(mut cq) = ConsumeQueue::open_with_segment_naming(
                        &path,
                        segment,
                        self.cq_byte_offset_names,
                    ) else {
                        continue;
                    };
                    let total = cq.len() as usize;
                    let base = queue_lock.read().unwrap().base_offset;
                    let mut read = 0usize;
                    while read < total {
                        let Ok(entries) = cq.read(read as u64, 1000) else {
                            break;
                        };
                        if entries.is_empty() {
                            break;
                        }
                        for entry in &entries {
                            if entry.commitlog_offset.max(0) as u64 == target {
                                let (messages, _, _) = self
                                    .read(&name, queue_id as i32, base + read as i64, 1)
                                    .ok()?;
                                return messages.into_iter().next();
                            }
                            read += 1;
                        }
                    }
                }
            }
            return None;
        }
        let (topic, queue_id, queue_offset) = self
            .message_indexes
            .read()
            .by_physical
            .get(&physical_offset)
            .cloned()?;
        let topic = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic = topic.read().unwrap();
        let queue = topic.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)
            .cloned()
    }

    fn cq_path(&self, topic: &str, queue_id: i32) -> Option<PathBuf> {
        let root = self.cq_root.as_ref()?;
        let topic_dir: std::borrow::Cow<'_, str> = if topic.contains(['/', '\\', ':']) {
            std::borrow::Cow::Owned(topic.replace(['/', '\\', ':'], "_"))
        } else {
            std::borrow::Cow::Borrowed(topic)
        };
        let queue = queue_id.to_string();
        let segment = "00000000000000000000";
        let modern = root.join("cq").join(&*topic_dir).join(&queue).join(segment);
        if modern.exists() {
            return Some(modern);
        }
        // 4.9.8 stores consume queues under `consumequeue/`.
        let legacy = root
            .join("consumequeue")
            .join(&*topic_dir)
            .join(&queue)
            .join(segment);
        if legacy.exists() {
            return Some(legacy);
        }
        Some(modern)
    }

    pub fn set_replica_writer(&self, tx: Sender<ReplicaCmd>) {
        *self.replica_tx.lock().unwrap() = Some(tx);
    }

    pub fn add_replica(&self, mut stream: std::net::TcpStream) {
        self.replica_active.store(true, Ordering::Relaxed);
        let _ = stream.set_nodelay(true);
        let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));
        // The replica announces the physical offset it already has, so a
        // reconnect resumes instead of replaying the whole log again.
        let resume_from = read_replica_position(&mut stream).unwrap_or(0);
        // Handshake done: acks may arrive minutes apart, so blocking reads.
        let _ = stream.set_read_timeout(None);
        self.replay_to(&mut stream, resume_from);
        let slot = Arc::new(AtomicI64::new(resume_from));
        self.replica_ack_slots
            .lock()
            .unwrap()
            .push(Arc::clone(&slot));
        if let Ok(mut reader) = stream.try_clone() {
            let acked = Arc::clone(&self.replica_acked);
            let ack_events = Arc::clone(&self.replica_ack_events);
            std::thread::spawn(move || {
                use std::io::Read;
                loop {
                    let mut buf = [0u8; 8];
                    if reader.read_exact(&mut buf).is_err() {
                        break;
                    }
                    let position = u64::from_be_bytes(buf) as i64;
                    slot.store(position, Ordering::Relaxed);
                    acked.fetch_max(position, Ordering::Relaxed);
                    ack_events.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        if let Some(tx) = self.replica_tx.lock().unwrap().as_ref() {
            let _ = tx.send(ReplicaCmd::Add(stream));
            return;
        }
        self.replicas.lock().unwrap().push(stream);
    }

    pub fn set_cq_segment_entries(&self, entries: u64) {
        self.cq_segment_entries
            .store(entries.max(1), Ordering::Relaxed);
    }

    pub fn set_sync_replicate(&self, enabled: bool, timeout_ms: u64) {
        self.sync_replicate.store(enabled, Ordering::Relaxed);
        self.replica_timeout_ms
            .store(timeout_ms.max(1), Ordering::Relaxed);
    }

    pub fn set_sync_flush(&self, enabled: bool) {
        self.sync_flush.store(enabled, Ordering::Relaxed);
    }

    pub fn sync_flush(&self) -> bool {
        self.sync_flush.load(Ordering::Relaxed)
    }

    pub fn set_replica_quorum(&self, quorum: usize) {
        self.replica_quorum.store(quorum.max(1), Ordering::Relaxed);
    }

    pub fn replica_acked(&self) -> i64 {
        self.replica_acked.load(Ordering::Relaxed)
    }

    fn replay_to(&self, stream: &mut std::net::TcpStream, from_offset: i64) {
        use std::io::Write;
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        for topic in topics {
            let topic = topic.read().unwrap();
            for queue in &topic.queues {
                let messages = queue.read().unwrap().messages.clone();
                for msg in messages {
                    if msg.physical_offset < from_offset {
                        continue;
                    }
                    let payload = msg.encode();
                    let mut frame = Vec::with_capacity(4 + payload.len());
                    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    frame.extend_from_slice(&payload);
                    if stream.write_all(&frame).is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// Number of attached replicas whose acked physical offset covers `target`.
    pub fn acked_replicas(&self, target: i64) -> usize {
        self.replica_ack_slots
            .lock()
            .unwrap()
            .iter()
            .filter(|slot| slot.load(Ordering::Relaxed) >= target)
            .count()
    }

    /// Physical position this broker has persisted; a replica sends it when it
    /// (re)connects so the master can resume from there.
    pub fn replica_position(&self) -> i64 {
        let mut max = 0i64;
        for log in &self.logs {
            let log = log.lock().unwrap();
            max = max.max(log.len() as i64);
        }
        max
    }

    fn broadcast_replica(&self, payload: &[u8]) {
        if let Some(tx) = self.replica_tx.lock().unwrap().as_ref() {
            let _ = tx.send(ReplicaCmd::Frame(payload.to_vec()));
            return;
        }
        let mut replicas = self.replicas.lock().unwrap();
        if replicas.is_empty() {
            return;
        }
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        replicas.retain_mut(|stream| {
            use std::io::Write;
            stream.write_all(&frame).is_ok()
        });
    }

    fn append_cq_batch(&self, msgs: &[StoredMessage], lens: Option<&Vec<usize>>) {
        let mut groups: HashMap<(String, i32), Vec<(usize, CqEntry)>> = HashMap::new();
        for (index, msg) in msgs.iter().enumerate() {
            let len = lens
                .and_then(|lens| lens.get(index).copied())
                .unwrap_or_else(|| msg.encode().len());
            let entry = CqEntry {
                commitlog_offset: msg.physical_offset,
                msg_size: len as i32,
                tag_hash: 0,
            };
            groups
                .entry((msg.topic.clone(), msg.queue_id))
                .or_default()
                .push((index, entry));
        }
        let mut map = self.cq.write().unwrap();
        for ((topic, queue_id), entries) in groups {
            let Some(path) = self.cq_path(&topic, queue_id) else {
                continue;
            };
            if let std::collections::hash_map::Entry::Vacant(entry) =
                map.entry((topic.clone(), queue_id))
            {
                match ConsumeQueue::open_with_segment_naming(
                    &path,
                    self.cq_segment_entries.load(Ordering::Relaxed),
                    self.cq_byte_offset_names,
                ) {
                    Ok(cq) => {
                        entry.insert(Mutex::new(cq));
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "open consume queue failed");
                        continue;
                    }
                }
            }
            let Some(cq) = map.get(&(topic, queue_id)) else {
                continue;
            };
            let mut cq = cq.lock().unwrap();
            let pending: Vec<CqEntry> = entries
                .into_iter()
                .filter(|(index, _)| {
                    let offset = msgs[*index].queue_offset;
                    cq.len() as i64 <= offset
                })
                .map(|(_, entry)| entry)
                .collect();
            if let Err(err) = cq.append_batch(&pending) {
                tracing::warn!(error = %err, "append consume queue batch failed");
            }
        }
    }

    fn append_cq(&self, msg: &StoredMessage, encoded_len: usize) {
        // One key allocation per append; the CQ path (and its topic-dir
        // escaping) is only needed when the handle is not cached yet.
        let key = (msg.topic.clone(), msg.queue_id);
        let mut map = self.cq.write().unwrap();
        if !map.contains_key(&key) {
            let Some(path) = self.cq_path(&msg.topic, msg.queue_id) else {
                return;
            };
            match ConsumeQueue::open_with_segment_naming(
                &path,
                self.cq_segment_entries.load(Ordering::Relaxed),
                self.cq_byte_offset_names,
            ) {
                Ok(cq) => {
                    map.insert(key.clone(), Mutex::new(cq));
                }
                Err(err) => {
                    tracing::warn!(error = %err, "open consume queue failed");
                    return;
                }
            }
        }
        let Some(cq) = map.get(&key) else {
            return;
        };
        let mut cq = cq.lock().unwrap();
        if cq.len() as i64 <= msg.queue_offset {
            let entry = CqEntry {
                commitlog_offset: msg.physical_offset,
                msg_size: if encoded_len == 0 {
                    msg.encode().len() as i32
                } else {
                    encoded_len as i32
                },
                tag_hash: 0,
            };
            if let Err(err) = cq.append(entry) {
                tracing::warn!(error = %err, "append consume queue failed");
            }
        }
    }

    pub fn prepare_half(&self, mut msg: StoredMessage) -> Result<StoredMessage> {
        if msg.queue_id < 0 || msg.queue_id >= self.queue_nums {
            msg.queue_id = 0;
        }
        msg.queue_offset = 0;
        msg.physical_offset = 0;
        let created_at_ms = mq_common::now_ms();
        if let Some(existing) = self.half.read().unwrap().get(&msg.msg_id) {
            return Ok(existing.msg.clone());
        }
        self.persist_half_event(&msg, "prepared", created_at_ms)?;
        let mut half_msg = msg.clone();
        half_msg.topic = mq_txn::HALF_TOPIC.to_string();
        half_msg.queue_id = 0;
        half_msg.queue_offset = 0;
        half_msg.physical_offset = 0;
        half_msg.properties = append_property(&half_msg.properties, "REAL_TOPIC", &msg.topic);
        half_msg.properties = append_property(
            &half_msg.properties,
            "REAL_QUEUE_ID",
            &msg.queue_id.to_string(),
        );
        half_msg.properties = append_property(
            &half_msg.properties,
            "REAL_QUEUE_OFFSET",
            &msg.queue_offset.to_string(),
        );
        self.append_internal(half_msg, true)?;
        self.half.write().unwrap().insert(
            msg.msg_id.clone(),
            HalfEntry {
                msg: msg.clone(),
                created_at_ms,
                check_count: 0,
                last_check_ms: 0,
            },
        );
        Ok(msg)
    }

    pub fn find_half(&self, tx_id: &str, msg_id: &str) -> Option<StoredMessage> {
        let half = self.half.read().unwrap();
        half.get(tx_id)
            .or_else(|| half.get(msg_id))
            .map(|entry| entry.msg.clone())
    }

    pub fn commit_half(&self, tx_id: &str, msg_id: &str) -> Result<Option<StoredMessage>> {
        let mut half = self.half.write().unwrap();
        let key = if half.contains_key(tx_id) {
            tx_id.to_string()
        } else if half.contains_key(msg_id) {
            msg_id.to_string()
        } else {
            return Ok(None);
        };
        let entry = half.remove(&key).unwrap();
        drop(half);
        self.persist_half_event(&entry.msg, "committed", entry.created_at_ms)?;
        self.append(entry.msg).map(Some)
    }

    pub fn pending_half_count(&self) -> usize {
        self.half.read().unwrap().len()
    }

    pub fn rollback_half(&self, tx_id: &str, msg_id: &str) -> bool {
        let mut half = self.half.write().unwrap();
        let key = if half.contains_key(tx_id) {
            tx_id.to_string()
        } else if half.contains_key(msg_id) {
            msg_id.to_string()
        } else {
            return false;
        };
        let entry = half.remove(&key).unwrap();
        drop(half);
        let _ = self.persist_half_event(&entry.msg, "rolled_back", entry.created_at_ms);
        true
    }

    /// Roll back half messages older than `timeout_ms`. Returns affected tx ids.
    pub fn expire_half(&self, timeout_ms: i64) -> Vec<String> {
        let now = mq_common::now_ms();
        let expired: Vec<String> = self
            .half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| now.saturating_sub(entry.created_at_ms) >= timeout_ms)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            self.rollback_half(id, id);
        }
        expired
    }

    pub fn schedule_delay(&self, msg: StoredMessage, due_at_ms: i64) {
        self.persist_delay_event(&msg, due_at_ms, "scheduled");
        if self.schedule_recalled.write().unwrap().remove(&msg.msg_id) {
            self.persist_schedule_recalled();
        }
        // 4.9.8 keeps delayed payloads under SCHEDULE_TOPIC_XXXX with the delay
        // level as queue id and REAL_TOPIC/REAL_QUEUE_ID in the properties.
        // Mirror that so admin tools and migrations see the same layout; the
        // in-memory queue below still drives the actual delivery.
        let delay_ms = (due_at_ms - mq_common::now_ms()).max(0);
        let level = schedule_level_for_delay_ms(delay_ms);
        let mut properties = msg.properties.clone();
        for (key, value) in [
            ("REAL_TOPIC", msg.topic.clone()),
            ("REAL_QUEUE_ID", msg.queue_id.to_string()),
            ("DELAY_LEVEL", level.to_string()),
        ] {
            properties.push_str(key);
            properties.push('\u{1}');
            properties.push_str(&value);
            properties.push('\u{2}');
        }
        let scheduled = StoredMessage {
            topic: SCHEDULE_TOPIC.to_string(),
            queue_id: level - 1,
            queue_offset: 0,
            physical_offset: 0,
            properties,
            ..msg.clone()
        };
        let _ = self.append(scheduled);
        self.delayed
            .write()
            .unwrap()
            .insert(msg.msg_id.clone(), (msg, due_at_ms));
    }

    /// Rebuild the in-memory delay queue from the persisted
    /// `SCHEDULE_TOPIC_XXXX` copies (4.9.8 restarts by re-scanning that topic).
    /// The due time is `store_timestamp + delayLevel`; `REAL_*` properties are
    /// stripped so consumers of the real topic never see them.
    pub fn recover_delayed_from_schedule(&self) -> usize {
        let mut recovered = 0usize;
        for queue_id in 0..self.queue_nums() {
            let max = self.max_offset(SCHEDULE_TOPIC, queue_id);
            if max <= 0 {
                continue;
            }
            let Ok((messages, _, _)) = self.read(SCHEDULE_TOPIC, queue_id, 0, max as usize) else {
                continue;
            };
            for message in messages {
                let mut real_topic = String::new();
                let mut real_queue = 0i32;
                let mut level = 0i32;
                let mut kept = String::new();
                for pair in message.properties.split('\u{2}').filter(|p| !p.is_empty()) {
                    let Some((key, value)) = pair.split_once('\u{1}') else {
                        continue;
                    };
                    match key {
                        "REAL_TOPIC" => real_topic = value.to_string(),
                        "REAL_QUEUE_ID" => real_queue = value.parse().unwrap_or(0),
                        "DELAY_LEVEL" => level = value.parse().unwrap_or(0),
                        _ => {
                            kept.push_str(key);
                            kept.push('\u{1}');
                            kept.push_str(value);
                            kept.push('\u{2}');
                        }
                    }
                }
                if real_topic.is_empty() || !(1..=18).contains(&level) {
                    continue;
                }
                if self
                    .schedule_recalled
                    .read()
                    .unwrap()
                    .contains(&message.msg_id)
                {
                    continue;
                }
                let delay_ms = DELAY_LEVEL_SECONDS[(level - 1) as usize] * 1_000;
                let due_at = message.store_timestamp + delay_ms;
                let restored = StoredMessage {
                    topic: real_topic,
                    queue_id: real_queue,
                    queue_offset: 0,
                    physical_offset: 0,
                    properties: kept,
                    ..message
                };
                self.delayed
                    .write()
                    .unwrap()
                    .entry(restored.msg_id.clone())
                    .or_insert((restored, due_at));
                recovered += 1;
            }
        }
        recovered
    }

    /// Cancel a scheduled delay message before it is delivered.
    pub fn cancel_delay(&self, msg_id: &str) -> Option<StoredMessage> {
        let removed = self.delayed.write().unwrap().remove(msg_id);
        if let Some((msg, due_at_ms)) = &removed {
            self.persist_delay_event(msg, *due_at_ms, "recalled");
        }
        if removed.is_some() {
            // Tombstone the persisted schedule copy so a restart does not
            // resurrect a recalled delay.
            self.schedule_recalled
                .write()
                .unwrap()
                .insert(msg_id.to_string());
            self.persist_schedule_recalled();
        }
        removed.map(|(msg, _)| msg)
    }

    pub fn due_delayed(&self, now_ms: i64) -> Vec<StoredMessage> {
        let due: Vec<String> = self
            .delayed
            .read()
            .unwrap()
            .iter()
            .filter(|(_, (_, due))| *due <= now_ms)
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::with_capacity(due.len());
        let mut delayed = self.delayed.write().unwrap();
        for id in due {
            if let Some((msg, due_at_ms)) = delayed.remove(&id) {
                self.persist_delay_event(&msg, due_at_ms, "delivered");
                out.push(msg);
            }
        }
        out
    }

    fn persist_delay_event(&self, msg: &StoredMessage, due_at_ms: i64, state: &str) {
        let Some(log) = &self.delay_log else {
            return;
        };
        let event = DelayEvent {
            msg: msg.clone(),
            due_at_ms,
            state: state.to_string(),
        };
        if let Ok(payload) = serde_json::to_vec(&event) {
            let mut log = log.lock().unwrap();
            let _ = log.append(&payload);
        }
    }

    /// Half messages due for another check-back.
    pub fn due_half(&self, min_age_ms: i64, backoff_ms: i64, max_check: u32) -> Vec<StoredMessage> {
        let now = mq_common::now_ms();
        let done = self.op_done.read().unwrap();
        self.half
            .read()
            .unwrap()
            .values()
            .filter(|entry| {
                !done.contains(&entry.msg.msg_id)
                    && entry.check_count < max_check
                    && now.saturating_sub(entry.created_at_ms) >= min_age_ms
                    && (entry.last_check_ms == 0
                        || now.saturating_sub(entry.last_check_ms) >= backoff_ms)
            })
            .map(|entry| entry.msg.clone())
            .collect()
    }

    pub fn is_op_done(&self, msg_id: &str) -> bool {
        self.op_done.read().unwrap().contains(msg_id)
    }

    /// `RESUME_CHECK_HALF_MESSAGE(323)`: reset a half message's check counter so
    /// the transaction checker picks it up again immediately.
    pub fn resume_half(&self, msg_id: &str) -> bool {
        let mut half = self.half.write().unwrap();
        match half.get_mut(msg_id) {
            Some(entry) => {
                entry.check_count = 0;
                entry.last_check_ms = 0;
                entry.created_at_ms = mq_common::now_ms();
                true
            }
            None => false,
        }
    }

    pub fn mark_checked(&self, tx_id: &str) {
        if let Some(entry) = self.half.write().unwrap().get_mut(tx_id) {
            entry.check_count = entry.check_count.saturating_add(1);
            entry.last_check_ms = mq_common::now_ms();
        }
    }

    pub fn pending_half(&self) -> Vec<HalfStatus> {
        let now = mq_common::now_ms();
        let done = self.op_done.read().unwrap();
        self.half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| !done.contains(&entry.msg.msg_id))
            .map(|(id, entry)| HalfStatus {
                tx_id: id.clone(),
                topic: entry.msg.topic.clone(),
                created_at_ms: entry.created_at_ms,
                check_count: entry.check_count,
                age_ms: now.saturating_sub(entry.created_at_ms),
            })
            .collect()
    }

    pub fn pending_count(&self) -> usize {
        self.half.read().unwrap().len()
    }

    /// Roll back Half messages whose check count reached `max_check`.
    pub fn expire_exhausted(&self, max_check: u32) -> Vec<String> {
        let expired: Vec<String> = self
            .half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| entry.check_count >= max_check)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            self.rollback_half(id, id);
        }
        expired
    }

    fn persist_half_event(
        &self,
        msg: &StoredMessage,
        state: &str,
        created_at_ms: i64,
    ) -> Result<()> {
        let Some(log) = &self.half_log else {
            return Ok(());
        };
        let event = HalfEvent {
            msg: msg.clone(),
            state: state.to_string(),
            created_at_ms,
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|e| MqError::Store(format!("encode half event: {e}")))?;
        let mut log = log.lock().unwrap();
        log.append(&payload)?;
        log.sync()?;
        if state != "prepared" {
            self.op_done.write().unwrap().insert(msg.msg_id.clone());
            if let Some(op_log) = &self.op_log {
                let op = OpEvent {
                    msg_id: msg.msg_id.clone(),
                    state: state.to_string(),
                    created_at_ms,
                    half_topic: mq_txn::HALF_TOPIC.to_string(),
                };
                if let Ok(op_payload) = serde_json::to_vec(&op) {
                    let mut op_log = op_log.lock().unwrap();
                    op_log.append(&op_payload)?;
                    op_log.sync()?;
                }
                let mut op_msg = msg.clone();
                op_msg.msg_id = mq_protocol::message::new_msg_id();
                op_msg.topic = mq_txn::OP_TOPIC.to_string();
                op_msg.queue_id = 0;
                op_msg.queue_offset = 0;
                op_msg.physical_offset = 0;
                op_msg.body = Bytes::from(format!("{}:{}", msg.msg_id, state).into_bytes());
                op_msg.properties = format!(
                    "HALF_MSG_ID\u{1}{}\u{2}HALF_STATE\u{1}{}\u{2}",
                    msg.msg_id, state
                );
                self.append_internal(op_msg, true)?;
            }
        }
        Ok(())
    }

    /// Number of persisted commit/rollback operation records.
    pub fn op_count(&self) -> usize {
        let Some(log) = &self.op_log else {
            return 0;
        };
        let mut log = log.lock().unwrap();
        log.scan().map(|records| records.len()).unwrap_or(0)
    }

    pub fn op_topic_count(&self) -> usize {
        self.read(mq_txn::OP_TOPIC, 0, 0, 10_000)
            .map(|(messages, _, _)| messages.len())
            .unwrap_or(0)
    }

    pub fn sync(&self) -> Result<()> {
        if let Some(writer) = &self.writer {
            writer.sync()?;
        } else {
            for log in &self.logs {
                let mut log = log.lock().unwrap();
                log.sync()?;
            }
        }
        if let Some(half) = &self.half_log {
            let mut half = half.lock().unwrap();
            half.sync()?;
        }
        if let Some(retry) = &self.retry_log {
            let mut retry = retry.lock().unwrap();
            retry.sync()?;
        }
        if let Some(delay) = &self.delay_log {
            let mut delay = delay.lock().unwrap();
            delay.sync()?;
        }
        if let Some(op) = &self.op_log {
            let mut op = op.lock().unwrap();
            op.sync()?;
        }
        if let Some(offset) = &self.offset_log {
            let mut offset = offset.lock().unwrap();
            offset.sync()?;
        }
        // ConsumeQueue and IndexFile were never fsynced before R575: a SYNC
        // flush ack could still lose the dispatch/index data on power loss.
        for queue in self.cq.read().unwrap().values() {
            queue.lock().unwrap().sync()?;
        }
        if let Some(index) = &self.index_file {
            index.lock().unwrap().flush()?;
        }
        Ok(())
    }

    /// `FLUSH_DISK_TIMEOUT` threshold for SYNC flush mode, from
    /// `MQ_FLUSH_TIMEOUT_MS` (RocketMQ's `syncFlushTimeout`, default 5000 ms).
    pub fn flush_timeout_ms() -> u64 {
        static TIMEOUT: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        *TIMEOUT.get_or_init(|| {
            std::env::var("MQ_FLUSH_TIMEOUT_MS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(5_000)
        })
    }

    pub fn register_subscription(
        &self,
        group: &str,
        topic: &str,
        sub_string: &str,
        expression_type: &str,
    ) {
        self.subscriptions.write().unwrap().insert(
            (group.to_string(), topic.to_string()),
            (sub_string.to_string(), expression_type.to_string()),
        );
    }

    pub fn subscription(&self, group: &str, topic: &str) -> Option<(String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .get(&(group.to_string(), topic.to_string()))
            .cloned()
    }

    /// Remove the subscription of `group` on `topic`; returns the removed
    /// filter expression when one existed.
    pub fn remove_subscription(&self, group: &str, topic: &str) -> Option<(String, String)> {
        self.subscriptions
            .write()
            .unwrap()
            .remove(&(group.to_string(), topic.to_string()))
    }

    /// Apply a lite push-consumer subscription action, mirroring upstream
    /// `LiteSubscriptionAction` (PARTIAL_ADD/REMOVE, COMPLETE_ADD/REMOVE).
    /// Returns the number of lite topics now bound.
    pub fn sync_lite_subscription(
        &self,
        group: &str,
        bind_topic: &str,
        action: &str,
        lite_topics: &[String],
    ) -> usize {
        let key = (group.to_string(), bind_topic.to_string());
        let mut subs = self.lite_subscriptions.write().unwrap();
        let entry = subs.entry(key).or_default();
        match action {
            "PARTIAL_ADD" => entry.extend(lite_topics.iter().cloned()),
            "PARTIAL_REMOVE" => {
                for topic in lite_topics {
                    entry.remove(topic);
                }
            }
            "COMPLETE_ADD" => {
                entry.clear();
                entry.extend(lite_topics.iter().cloned());
            }
            "COMPLETE_REMOVE" => entry.clear(),
            _ => {}
        }
        let len = entry.len();
        if len == 0 {
            subs.retain(|(existing_group, existing_topic), set| {
                !(existing_group == group && existing_topic == bind_topic && set.is_empty())
            });
        }
        len
    }

    pub fn lite_subscriptions(&self, group: &str, bind_topic: &str) -> Vec<String> {
        self.lite_subscriptions
            .read()
            .unwrap()
            .get(&(group.to_string(), bind_topic.to_string()))
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn register_consumer_model(&self, group: &str, model: &str) {
        if !group.is_empty() && !model.is_empty() {
            self.consumer_models
                .write()
                .unwrap()
                .insert(group.to_string(), model.to_string());
        }
    }

    pub fn is_broadcast_consumer(&self, group: &str) -> bool {
        self.consumer_models
            .read()
            .unwrap()
            .get(group)
            .map(|model| model.eq_ignore_ascii_case("BROADCASTING"))
            .unwrap_or(false)
    }

    pub fn register_consumer(&self, group: &str, client_id: &str) {
        self.consumers
            .write()
            .unwrap()
            .entry(group.to_string())
            .or_default()
            .insert(client_id.to_string(), Instant::now());
    }

    pub fn register_consumer_addr(&self, group: &str, client_id: &str, addr: &str) {
        self.register_consumer(group, client_id);
        if !addr.is_empty() {
            self.consumer_addrs
                .write()
                .unwrap()
                .insert(client_id.to_string(), addr.to_string());
        }
    }

    pub fn consumer_addr(&self, client_id: &str) -> String {
        self.consumer_addrs
            .read()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:0".to_string())
    }

    pub fn register_producer(&self, group: &str, client_id: &str, addr: &str) {
        self.producers
            .write()
            .unwrap()
            .entry(group.to_string())
            .or_default()
            .insert(client_id.to_string(), Instant::now());
        if !addr.is_empty() {
            self.producer_addrs
                .write()
                .unwrap()
                .insert(client_id.to_string(), addr.to_string());
        }
    }

    /// 4.9.8 `GET_ALL_PRODUCER_INFO`: (group, clientId, address, lastSeenMs).
    pub fn producer_table(&self) -> Vec<(String, String, String, i64)> {
        let now = mq_common::now_ms();
        let producers = self.producers.read().unwrap();
        let addrs = self.producer_addrs.read().unwrap();
        let mut out = Vec::new();
        for (group, clients) in producers.iter() {
            for (client_id, seen) in clients.iter() {
                let elapsed = seen.elapsed().as_millis() as i64;
                out.push((
                    group.clone(),
                    client_id.clone(),
                    addrs.get(client_id).cloned().unwrap_or_default(),
                    now - elapsed,
                ));
            }
        }
        out
    }

    pub fn producer_clients(&self, group: &str) -> Vec<String> {
        self.producers
            .read()
            .unwrap()
            .get(group)
            .map(|ids| ids.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn producer_addr(&self, client_id: &str) -> String {
        self.producer_addrs
            .read()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:0".to_string())
    }

    pub fn unregister_client(&self, client_id: &str) {
        let mut groups = self.consumers.write().unwrap();
        for ids in groups.values_mut() {
            ids.remove(client_id);
        }
        groups.retain(|_, ids| !ids.is_empty());
        self.consumer_addrs.write().unwrap().remove(client_id);
        let mut producers = self.producers.write().unwrap();
        for ids in producers.values_mut() {
            ids.remove(client_id);
        }
        producers.retain(|_, ids| !ids.is_empty());
        self.producer_addrs.write().unwrap().remove(client_id);
    }

    pub fn consumer_ids(&self, group: &str) -> Vec<String> {
        let now = Instant::now();
        self.consumers
            .read()
            .unwrap()
            .get(group)
            .map(|ids| {
                ids.iter()
                    .filter(|(_, seen)| now.duration_since(**seen) < Duration::from_secs(60))
                    .map(|(id, _)| id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub async fn wait_for_message(&self) {
        self.notify.notified().await;
    }

    fn read_from_cq(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max: usize,
    ) -> Option<Result<(Vec<StoredMessage>, i64, i64)>> {
        if max == 0 {
            return None;
        }
        let path = self.cq_path(topic, queue_id)?;
        let mut cq = ConsumeQueue::open_with_segment_naming(
            &path,
            self.cq_segment_entries.load(Ordering::Relaxed),
            self.cq_byte_offset_names,
        )
        .ok()?;
        if cq.is_empty() {
            return None;
        }
        let base = self
            .topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().base_offset)
            })
            .unwrap_or(0);
        // A preallocated RocketMQ segment reports 300k entries from its size;
        // the lazy seed holds the real count. Zero-filled slots end the run.
        let seeded = self
            .topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().len)
            })
            .unwrap_or(cq.len() as i64);
        let len = base + seeded;
        let start = offset.max(base).min(len);
        let mut entries = cq.read((start - base) as u64, max).ok()?;
        entries.retain(|entry| entry.commitlog_offset != 0 || entry.msg_size != 0);
        entries.truncate((len - start).max(0) as usize);
        let mut out = Vec::with_capacity(entries.len());
        // A queue is always appended to the same CommitLog shard.
        let shard = queue_id.rem_euclid(self.shards as i32) as usize;
        let log = self.logs.get(shard)?;
        let mut log = log.lock().unwrap();
        for (i, entry) in entries.into_iter().enumerate() {
            let payload = match log.read_at(entry.commitlog_offset.max(0) as u64) {
                Ok(payload) => payload,
                Err(_) => return None,
            };
            match StoredMessage::decode(&payload) {
                Ok((mut msg, _)) => {
                    msg.queue_offset = start + i as i64;
                    msg.queue_id = queue_id;
                    msg.physical_offset = entry.commitlog_offset;
                    out.push(msg);
                }
                Err(_) => return None,
            }
        }
        Some(Ok((out, start, len)))
    }

    pub fn read(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max: usize,
    ) -> Result<(Vec<StoredMessage>, i64, i64)> {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(t) = topic_lock else {
            return Ok((Vec::new(), 0, 0));
        };
        if let Some(result) = self.read_from_cq(topic, queue_id, offset, max) {
            return result;
        }
        let t = t.read().unwrap();
        if queue_id < 0 || queue_id >= t.queues.len() as i32 {
            return Err(MqError::Invalid(format!(
                "queue id {queue_id} out of range for topic {topic}"
            )));
        }
        let queue = t.queues[queue_id as usize].read().unwrap();
        let base = queue.base_offset;
        let len = base + queue.messages.len() as i64;
        let start = offset.max(base).min(len);
        let start_rel = (start - base) as usize;
        let end = (start_rel + max).min(queue.messages.len());
        Ok((queue.messages[start_rel..end].to_vec(), start, len))
    }

    pub fn max_offset(&self, topic: &str, queue_id: i32) -> i64 {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        topic_lock
            .and_then(|t| {
                t.read().unwrap().queues.get(queue_id as usize).map(|q| {
                    let q = q.read().unwrap();
                    q.base_offset + q.len
                })
            })
            .unwrap_or(0)
    }

    pub fn find_by_msg_id(&self, msg_id: &str) -> Option<StoredMessage> {
        if let Some((topic, queue_id, offset)) =
            self.message_indexes.read().by_id.get(msg_id).cloned()
        {
            if let Some(topic) = self.topics.read().unwrap().get(&topic).cloned() {
                let topic = topic.read().unwrap();
                if let Some(queue) = topic.queues.get(queue_id as usize) {
                    let queue = queue.read().unwrap();
                    let rel = offset - queue.base_offset;
                    if rel >= 0 {
                        if let Some(msg) = queue.messages.get(rel as usize) {
                            return Some(msg.clone());
                        }
                    }
                }
            }
        }
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        for topic in topics {
            for queue in &topic.read().unwrap().queues {
                let queue = queue.read().unwrap();
                if let Some(msg) = queue.messages.iter().find(|m| m.msg_id == msg_id) {
                    return Some(msg.clone());
                }
            }
        }
        None
    }

    /// Monotonic retry counter per original message. The Java client always
    /// sends `originMsgId` of the *original* message, so incrementing the
    /// origin's stored `reconsume_times` would loop at 1 forever.
    pub fn next_retry_times(&self, origin_msg_id: &str, base: i32) -> i32 {
        let mut counts = self.retry_counts.write().unwrap();
        let current = counts.get(origin_msg_id).copied().unwrap_or(base);
        let next = current.saturating_add(1);
        counts.insert(origin_msg_id.to_string(), next);
        if let Some(log) = &self.retry_log {
            if let Ok(payload) = serde_json::to_vec(&(origin_msg_id.to_string(), next)) {
                let mut log = log.lock().unwrap();
                let _ = log.append(&payload);
            }
        }
        next
    }

    pub fn min_offset(&self, topic: &str, queue_id: i32) -> i64 {
        self.topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().base_offset)
            })
            .unwrap_or(0)
    }

    /// `MessageStore#getOffsetInQueueByTime`: queue offset of the first message
    /// whose store timestamp is >= `timestamp_ms`. A negative timestamp means
    /// "current max offset"; an empty/unknown queue yields the queue's min
    /// offset; a timestamp past the last message yields the max offset.
    pub fn offset_by_timestamp(&self, topic: &str, queue_id: i32, timestamp_ms: i64) -> i64 {
        if timestamp_ms < 0 {
            return self.max_offset(topic, queue_id);
        }
        let topic_key = topic.to_string();
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(topic_lock) = topic_lock else {
            return 0;
        };
        let topic = topic_lock.read().unwrap();
        let Some(queue_lock) = topic.queues.get(queue_id as usize) else {
            return 0;
        };
        let queue = queue_lock.read().unwrap();
        if self.lazy {
            self.ensure_lazy_id_index();
            let max = queue.base_offset + queue.len;
            if let Some(entries) = self.time_index.read().get(&(topic_key, queue_id)) {
                let index = entries.partition_point(|(_, stored_at, _)| *stored_at < timestamp_ms);
                if let Some((position, _, _)) = entries.get(index) {
                    return *position;
                }
            }
            return max;
        }
        let Some(first) = queue.messages.first() else {
            return queue.base_offset;
        };
        if timestamp_ms <= first.store_timestamp {
            return first.queue_offset;
        }
        for msg in &queue.messages {
            if msg.store_timestamp >= timestamp_ms {
                return msg.queue_offset;
            }
        }
        queue.base_offset + queue.len
    }

    /// `MessageStore#getEarliestMessageTime`: `-1` when the queue has no data.
    pub fn earliest_store_time(&self, topic: &str, queue_id: i32) -> i64 {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(topic_lock) = topic_lock else {
            return -1;
        };
        let topic = topic_lock.read().unwrap();
        let Some(queue_lock) = topic.queues.get(queue_id as usize) else {
            return -1;
        };
        let queue = queue_lock.read().unwrap();
        queue
            .messages
            .first()
            .map(|msg| msg.store_timestamp)
            .unwrap_or(-1)
    }

    /// `VIEW_MESSAGE_BY_ID` (33): the message stored at a commitlog physical
    /// offset. RocketMQ's admin tool decodes an offset msgId into this offset.
    pub fn find_by_physical(&self, physical_offset: i64) -> Option<StoredMessage> {
        self.message_by_physical(physical_offset)
    }

    /// Every stored consumer offset as (group, topic, queue_id, offset).
    pub fn all_consumer_offsets(&self) -> Vec<(String, String, i32, i64)> {
        self.offsets
            .read()
            .unwrap()
            .iter()
            .map(|(key, offset)| (key.group.clone(), key.topic.clone(), key.queue_id, *offset))
            .collect()
    }

    pub fn consumer_progress(&self, group: &str) -> Vec<(String, i32, i64, i64)> {
        let entries: Vec<(String, i32, i64)> = self
            .offsets
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.group == group)
            .map(|(k, offset)| (k.topic.clone(), k.queue_id, *offset))
            .collect();
        let topics: HashMap<String, Arc<RwLock<TopicState>>> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        entries
            .into_iter()
            .map(|(topic, queue_id, consumer_offset)| {
                let broker_offset = topics
                    .get(&topic)
                    .and_then(|t| {
                        t.read().unwrap().queues.get(queue_id as usize).map(|q| {
                            let q = q.read().unwrap();
                            q.base_offset + q.len
                        })
                    })
                    .unwrap_or(0);
                (topic, queue_id, consumer_offset, broker_offset)
            })
            .collect()
    }

    pub fn query_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        self.try_query_offset(group, topic, queue_id).unwrap_or(0)
    }

    /// Consumer offset for `(group, topic, queue)`, or `None` when the group has
    /// never committed one. The Remoting `QUERY_CONSUMER_OFFSET` handler needs
    /// the distinction: RocketMQ answers `QUERY_NOT_FOUND (22)` so the client
    /// applies `CONSUME_FROM_LAST_OFFSET` instead of replaying from 0.
    pub fn try_query_offset(&self, group: &str, topic: &str, queue_id: i32) -> Option<i64> {
        self.offsets
            .read()
            .unwrap()
            .get(&OffsetKey {
                group: group.to_string(),
                topic: topic.to_string(),
                queue_id,
            })
            .copied()
    }

    /// Groups that have at least one committed offset (even without a
    /// registered subscription group yet).
    pub fn offset_groups(&self) -> Vec<String> {
        let offsets = self.offsets.read().unwrap();
        let mut groups: Vec<String> = offsets.keys().map(|key| key.group.clone()).collect();
        groups.sort();
        groups.dedup();
        groups
    }

    pub fn consumer_offsets(&self, group: &str) -> Vec<(String, i32, i64)> {
        self.offsets
            .read()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.group == group)
            .map(|(key, offset)| (key.topic.clone(), key.queue_id, *offset))
            .collect()
    }

    pub fn consumer_clients(&self, group: &str) -> Vec<String> {
        self.consumers
            .read()
            .unwrap()
            .get(group)
            .map(|clients| clients.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn topic_names(&self) -> Vec<String> {
        self.topics.read().unwrap().keys().cloned().collect()
    }

    pub fn subscription_groups(&self) -> Vec<String> {
        let mut groups: Vec<String> = self
            .consumers
            .read()
            .unwrap()
            .keys()
            .cloned()
            .chain(
                self.subscriptions
                    .read()
                    .unwrap()
                    .keys()
                    .map(|(g, _)| g.clone()),
            )
            .chain(self.extra_groups.read().unwrap().iter().cloned())
            .collect();
        groups.sort();
        groups.dedup();
        groups
    }

    pub fn create_subscription_group(&self, group: &str) {
        self.extra_groups.write().unwrap().insert(group.to_string());
        self.persist_admin_meta();
    }

    pub fn delete_subscription_group(&self, group: &str) {
        self.extra_groups.write().unwrap().remove(group);
        self.consumers.write().unwrap().remove(group);
        self.subscriptions
            .write()
            .unwrap()
            .retain(|(g, _), _| g != group);
        self.offsets
            .write()
            .unwrap()
            .retain(|key, _| key.group != group);
        self.persist_admin_meta();
    }

    fn admin_meta_path(&self) -> Option<PathBuf> {
        self.cq_root
            .as_ref()
            .map(|root| root.join("admin_meta.json"))
    }

    fn persist_admin_meta(&self) {
        let Some(path) = self.admin_meta_path() else {
            return;
        };
        let body = serde_json::json!({
            "topics": self.topic_names(),
            "groups": self.subscription_groups(),
        });
        if let Ok(bytes) = serde_json::to_vec(&body) {
            let _ = std::fs::write(path, bytes);
        }
    }

    pub fn load_admin_meta(&self) {
        let Some(path) = self.admin_meta_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(path) else {
            return;
        };
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return;
        };
        if let Some(topics) = value.get("topics").and_then(|v| v.as_array()) {
            for topic in topics.iter().filter_map(|v| v.as_str()) {
                let mut topics = self.topics.write().unwrap();
                topics.entry(topic.to_string()).or_insert_with(|| {
                    Arc::new(RwLock::new(TopicState {
                        queues: (0..self.queue_nums)
                            .map(|_| {
                                RwLock::new(QueueState {
                                    messages: Vec::new(),
                                    base_offset: 0,
                                    len: 0,
                                })
                            })
                            .collect(),
                    }))
                });
            }
        }
        if let Some(groups) = value.get("groups").and_then(|v| v.as_array()) {
            let mut extra = self.extra_groups.write().unwrap();
            for group in groups.iter().filter_map(|v| v.as_str()) {
                extra.insert(group.to_string());
            }
        }
    }

    /// Permission bits for a topic (defaults to read+write).
    pub fn topic_perm(&self, topic: &str) -> u8 {
        *self.topic_perms.read().unwrap().get(topic).unwrap_or(&6)
    }

    /// Override the permission bits for a topic.
    pub fn set_topic_perm(&self, topic: &str, perm: u8) {
        let snapshot = {
            let mut perms = self.topic_perms.write().unwrap();
            perms.insert(topic.to_string(), perm);
            perms.clone()
        };
        self.persist_topic_perms(&snapshot);
    }

    fn topic_perms_path(&self) -> Option<std::path::PathBuf> {
        if self.root.as_os_str().is_empty() {
            None
        } else {
            Some(self.root.join("topic_perms.json"))
        }
    }

    fn persist_topic_perms(&self, perms: &HashMap<String, u8>) {
        let Some(path) = self.topic_perms_path() else {
            return;
        };
        if let Ok(bytes) = serde_json::to_vec(perms) {
            let _ = std::fs::write(path, bytes);
        }
    }

    /// Restore per-topic permissions written by [`Self::set_topic_perm`].
    fn load_topic_perms(&self) {
        let Some(path) = self.topic_perms_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(path) else {
            return;
        };
        let Ok(perms) = serde_json::from_slice::<HashMap<String, u8>>(&bytes) else {
            return;
        };
        self.topic_perms.write().unwrap().extend(perms);
    }

    pub fn create_topic(&self, topic: &str) {
        let mut topics = self.topics.write().unwrap();
        if topics.contains_key(topic) {
            return;
        }
        topics.insert(
            topic.to_string(),
            Arc::new(RwLock::new(TopicState {
                queues: (0..self.queue_nums)
                    .map(|_| {
                        RwLock::new(QueueState {
                            messages: Vec::new(),
                            base_offset: 0,
                            len: 0,
                        })
                    })
                    .collect(),
            })),
        );
        drop(topics);
        self.persist_admin_meta();
    }

    pub fn delete_topic(&self, topic: &str) {
        self.topic_perms.write().unwrap().remove(topic);
        self.topics.write().unwrap().remove(topic);
        self.message_indexes
            .write()
            .by_id
            .retain(|_, (t, _, _)| t != topic);
        for dedup in &self.dedup {
            dedup.lock().unwrap().retain(|(t, _), _| t != topic);
        }
        self.offsets
            .write()
            .unwrap()
            .retain(|key, _| key.topic != topic);
        self.cq.write().unwrap().retain(|(t, _), _| t != topic);
        if let Some(root) = &self.cq_root {
            let topic_dir = root.join("cq").join(topic.replace(['/', '\\', ':'], "_"));
            let _ = std::fs::remove_dir_all(topic_dir);
        }
        self.persist_admin_meta();
    }

    /// Every (group, topic, sub, expression) subscription record.
    pub fn subscriptions(&self) -> Vec<(String, String, String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .iter()
            .map(|((group, topic), (sub, expr))| {
                (group.clone(), topic.clone(), sub.clone(), expr.clone())
            })
            .collect()
    }

    /// Consumer groups with a registered subscription for `topic`.
    pub fn groups_subscribed_to(&self, topic: &str) -> Vec<String> {
        let mut groups: Vec<String> = self
            .subscriptions()
            .into_iter()
            .filter(|(_, known, _, _)| known == topic)
            .map(|(group, _, _, _)| group)
            .collect();
        groups.sort();
        groups.dedup();
        groups
    }

    pub fn subscriptions_for_group(&self, group: &str) -> Vec<(String, String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .iter()
            .filter(|((g, _), _)| g == group)
            .map(|((_, topic), (sub, expr))| (topic.clone(), sub.clone(), expr.clone()))
            .collect()
    }

    pub fn update_offset(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        let offset = offset.max(0);
        self.offsets.write().unwrap().insert(
            OffsetKey {
                group: group.to_string(),
                topic: topic.to_string(),
                queue_id,
            },
            offset,
        );
        if let Some(log) = &self.offset_log {
            if let Ok(payload) =
                serde_json::to_vec(&(group.to_string(), topic.to_string(), queue_id, offset))
            {
                let mut log = log.lock().unwrap();
                let _ = log.append(&payload);
            }
        }
    }
}

/// Read the resume offset a replica sends right after connecting.
fn read_replica_position(stream: &mut std::net::TcpStream) -> Option<i64> {
    use std::io::Read;
    let _ = stream.set_read_timeout(Some(Duration::from_millis(2000)));
    let mut buf = [0u8; 8];
    stream.read_exact(&mut buf).ok()?;
    Some(u64::from_be_bytes(buf) as i64)
}

pub fn run_replica_writer(rx: Receiver<ReplicaCmd>) {
    use std::io::Write;
    let mut streams: Vec<std::net::TcpStream> = Vec::new();
    while let Ok(cmd) = rx.recv() {
        match cmd {
            ReplicaCmd::Add(stream) => streams.push(stream),
            ReplicaCmd::Frame(payload) => {
                let mut frame = Vec::with_capacity(4 + payload.len());
                frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                frame.extend_from_slice(&payload);
                streams.retain_mut(|stream| stream.write_all(&frame).is_ok());
            }
        }
    }
}

fn append_property(properties: &str, key: &str, value: &str) -> String {
    use mq_protocol::message::{NAME_VALUE_SEPARATOR, PROPERTY_SEPARATOR};
    let mut out = properties.to_string();
    if !out.is_empty() && !out.ends_with(PROPERTY_SEPARATOR) {
        out.push(PROPERTY_SEPARATOR);
    }
    out.push_str(key);
    out.push(NAME_VALUE_SEPARATOR);
    out.push_str(value);
    out.push(PROPERTY_SEPARATOR);
    out
}

/// Visit each index key (KEYS values plus the message id) without allocating.
fn for_each_index_key(msg: &StoredMessage, mut visit: impl FnMut(&str)) {
    let mut keys: Vec<&str> = Vec::with_capacity(4);
    if let Some(value) = mq_protocol::message::property_value_ref(&msg.properties, "KEYS") {
        keys.extend(value.split_whitespace());
    }
    keys.push(msg.msg_id.as_str());
    keys.sort_unstable();
    keys.dedup();
    for key in keys {
        visit(key);
    }
}

fn index_keys(msg: &StoredMessage) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(value) = mq_protocol::message::property_value(&msg.properties, "KEYS") {
        keys.extend(value.split_whitespace().map(str::to_string));
    }
    keys.push(msg.msg_id.clone());
    keys.sort();
    keys.dedup();
    keys
}

fn index_capacity() -> (u32, u32) {
    if cfg!(test) {
        (4096, 65536)
    } else {
        (5_000_000, 20_000_000)
    }
}

fn dedup_shard(topic: &str, msg_id: &str) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    topic.hash(&mut hasher);
    msg_id.hash(&mut hasher);
    (hasher.finish() as usize) % 16
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    static ASYNC_INDEX_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn async_index_log_queue_applies_backpressure() {
        let _guard = ASYNC_INDEX_TEST_LOCK.lock().unwrap();
        std::env::set_var("MQ_INDEX_LOG_DELAY_MS", "20");
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-async-bp-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open_sharded_with_group_segment_opts(
            &dir,
            8,
            1,
            false,
            64 * 1024 * 1024,
            true,
            true,
            true,
        )
        .unwrap();
        for i in 0..300 {
            let mut msg = sample("async-bp", 0);
            msg.msg_id = format!("BP{i}");
            store.append_batch(vec![msg]).unwrap();
        }
        let pending = index_log_pending();
        assert!(pending > 0, "queue should hold entries, pending={pending}");
        for _ in 0..200 {
            if index_log_pending() == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(index_log_pending(), 0, "queue should drain");
        drop(store);
        std::env::remove_var("MQ_INDEX_LOG_DELAY_MS");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn sample(topic: &str, queue_id: i32) -> StoredMessage {
        StoredMessage {
            msg_id: "00112233445566778899AABBCCDDEEFF".into(),
            topic: topic.into(),
            queue_id,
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
            body: Bytes::from_static(b"hello"),
            properties: String::new(),
        }
    }

    #[test]
    fn broadcast_consumer_model_is_tracked_per_group() {
        let store = BrokerStore::new(1);
        assert!(!store.is_broadcast_consumer("g1"));
        store.register_consumer_model("g1", "BROADCASTING");
        assert!(store.is_broadcast_consumer("g1"));
        store.register_consumer_model("g2", "CLUSTERING");
        assert!(!store.is_broadcast_consumer("g2"));
    }

    #[test]
    fn sync_flush_mode_persists_before_ack() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-syncflush-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            store.set_sync_flush(true);
            assert!(store.sync_flush());
            let mut msg = sample("orders", 0);
            msg.msg_id = "SYNC-1".into();
            store.append(msg).unwrap();
        }
        let store = BrokerStore::open(&dir, 1).unwrap();
        assert!(store.find_by_msg_id("SYNC-1").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_flushes_consume_queue_and_index() {
        // R575: SYNC flush used to fsync commitlog-family logs only. The
        // ConsumeQueue and IndexFile (mmap) must be forced too, otherwise an
        // acknowledged SYNC send can lose its dispatch data on power loss.
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-sync-cq-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        store.set_sync_flush(true);
        let mut msg = sample("syncq", 0);
        msg.msg_id = "SYNC-CQ-1".into();
        store.append(msg).unwrap();
        store.sync().unwrap();

        let cq = dir
            .join("cq")
            .join("syncq")
            .join("0")
            .join("00000000000000000000");
        assert!(cq.exists(), "consume queue file missing at {cq:?}");
        assert!(
            std::fs::metadata(&cq).unwrap().len() >= 20,
            "consume queue entry not persisted"
        );
        let index = dir.join("indexfile");
        assert!(index.exists(), "index file missing at {index:?}");
        assert!(std::fs::metadata(&index).unwrap().len() > 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn index_file_supports_key_and_time_queries_across_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-indexfile-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            let mut msg = sample("orders", 0);
            msg.msg_id = "KEY-1".into();
            msg.born_timestamp = 1_000;
            msg.properties = "KEYS\u{1}K1 K2\u{2}".into();
            store.append(msg).unwrap();
            let mut other = sample("orders", 0);
            other.msg_id = "KEY-2".into();
            other.born_timestamp = 2_000;
            other.properties = "KEYS\u{1}K2\u{2}".into();
            store.append(other).unwrap();
        }
        let store = BrokerStore::open(&dir, 1).unwrap();
        let by_key = store.query_by_key("orders", "K1", 10).unwrap();
        assert_eq!(by_key.len(), 1);
        assert_eq!(by_key[0].msg_id, "KEY-1");
        let by_time = store.query_by_time(1_000, 1_500, 10).unwrap();
        assert!(by_time.iter().any(|msg| msg.msg_id == "KEY-1"));
        assert!(!by_time.iter().any(|msg| msg.msg_id == "KEY-2"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn message_index_survives_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-index-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            let mut msg = sample("orders", 0);
            msg.msg_id = "IDX-MSG".into();
            store.append(msg).unwrap();
        }
        let store = BrokerStore::open(&dir, 1).unwrap();
        let found = store.find_by_msg_id("IDX-MSG").expect("index hit");
        assert_eq!(found.msg_id, "IDX-MSG");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consume_queue_persists_offsets() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-cq-persist-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut a = sample("orders", 0);
        a.msg_id = "CQ-A".into();
        store.append(a).unwrap();
        let mut b = sample("orders", 0);
        b.msg_id = "CQ-B".into();
        store.append(b).unwrap();
        drop(store);

        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut c = sample("orders", 0);
        c.msg_id = "CQ-C".into();
        store.append(c).unwrap();
        let mut cq = ConsumeQueue::open(
            dir.join("cq")
                .join("orders")
                .join("0")
                .join("00000000000000000000"),
        )
        .unwrap();
        assert_eq!(cq.len(), 3);
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 3);
        let (msgs, start, len) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (0, 3, 3));
        for (i, msg) in msgs.iter().enumerate() {
            assert_eq!(msg.queue_offset, i as i64);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consume_queue_multi_shard_read() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-cq-shard-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open_sharded(&dir, 4, 2).unwrap();
        let mut a = sample("orders", 1);
        a.msg_id = "CQ-S1".into();
        store.append(a).unwrap();
        let mut b = sample("orders", 3);
        b.msg_id = "CQ-S3".into();
        store.append(b).unwrap();
        let (one, _, len1) = store.read("orders", 1, 0, 10).unwrap();
        let (three, _, len3) = store.read("orders", 3, 0, 10).unwrap();
        assert_eq!((len1, one.len()), (1, 1));
        assert_eq!((len3, three.len()), (1, 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consume_queue_repair_on_open() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-cq-repair-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            for i in 0..2 {
                let mut msg = sample("orders", 0);
                msg.msg_id = format!("REPAIR-{i}");
                store.append(msg).unwrap();
            }
        }
        let path = dir
            .join("cq")
            .join("orders")
            .join("0")
            .join("00000000000000000000");
        {
            let mut cq = ConsumeQueue::open(&path).unwrap();
            cq.append(CqEntry {
                commitlog_offset: 0,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
            assert_eq!(cq.len(), 3);
        }
        let store = BrokerStore::open(&dir, 1).unwrap();
        let (msgs, _, len) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!(len, 2);
        assert_eq!(msgs.len(), 2);
        let cq = ConsumeQueue::open(&path).unwrap();
        assert_eq!(cq.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_advances_base_offset() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retain-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        for i in 0..10 {
            let mut msg = sample("orders", 0);
            msg.msg_id = format!("RET-{i}");
            store.append(msg).unwrap();
        }
        assert_eq!(store.retain(5, 0, 0).unwrap(), 5);
        assert_eq!(store.retained_dropped(), 5);
        assert_eq!(store.min_offset("orders", 0), 5);
        let (msgs, start, len) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (5, 10, 5));
        assert_eq!(msgs[0].queue_offset, 5);
        assert_eq!(msgs[4].queue_offset, 9);
        let cq_path = dir
            .join("cq")
            .join("orders")
            .join("0")
            .join("00000000000000000000");
        let cq = ConsumeQueue::open(cq_path).unwrap();
        assert_eq!(cq.len(), 5);
        assert!(store.find_by_msg_id("RET-0").is_none());
        assert!(store.find_by_msg_id("RET-9").is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_by_bytes() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retain-bytes-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        for i in 0..10 {
            let mut msg = sample("bytes", 0);
            msg.msg_id = format!("BYTES-{i}");
            msg.body = bytes::Bytes::from_static(b"12345");
            store.append(msg).unwrap();
        }
        assert_eq!(store.retain(0, 15, 0).unwrap(), 7);
        assert_eq!(store.retained_dropped(), 7);
        let (msgs, start, len) = store.read("bytes", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (7, 10, 3));
        assert_eq!(store.min_offset("bytes", 0), 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_by_age() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retain-age-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        for i in 0..10 {
            let mut msg = sample("age", 0);
            msg.msg_id = format!("AGE-{i}");
            if i >= 7 {
                msg.born_timestamp = mq_common::now_ms();
            }
            store.append(msg).unwrap();
        }
        assert_eq!(store.retain(0, 0, 1000).unwrap(), 7);
        assert_eq!(store.retained_dropped(), 7);
        let (msgs, start, len) = store.read("age", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (7, 10, 3));
        assert_eq!(store.min_offset("age", 0), 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_drops_cq_segments_when_aligned() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retain-seg-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        store.set_cq_segment_entries(4);
        for i in 0..10 {
            let mut msg = sample("segret", 0);
            msg.msg_id = format!("SEGRET-{i}");
            store.append(msg).unwrap();
        }
        assert_eq!(store.retain(6, 0, 0).unwrap(), 4);
        let (msgs, start, len) = store.read("segret", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (4, 10, 6));
        assert_eq!(msgs[0].queue_offset, 4);
        assert_eq!(msgs[5].queue_offset, 9);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn admin_meta_survives_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-admin-meta-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        store.create_topic("EMPTY_TOPIC");
        store.create_subscription_group("empty_group");
        drop(store);
        let reopened = BrokerStore::open(&dir, 1).unwrap();
        assert!(reopened.topic_names().iter().any(|t| t == "EMPTY_TOPIC"));
        assert!(reopened
            .subscription_groups()
            .iter()
            .any(|g| g == "empty_group"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopen_preserves_physical_offsets() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-physical-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut expected = Vec::new();
        for i in 0..5 {
            let mut msg = sample("phys", 0);
            msg.msg_id = format!("PHYS-{i}");
            expected.push(store.append(msg).unwrap().physical_offset);
        }
        drop(store);
        let reopened = BrokerStore::open(&dir, 1).unwrap();
        let (messages, _, _) = reopened.read("phys", 0, 0, 10).unwrap();
        let offsets: Vec<_> = messages.iter().map(|m| m.physical_offset).collect();
        assert_eq!(offsets, expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn batch_append_persists_physical_offsets() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-batch-physical-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut batch = Vec::new();
        for i in 0..4 {
            let mut msg = sample("batchphys", 0);
            msg.msg_id = format!("BATCH-PHYS-{i}");
            batch.push(msg);
        }
        let persisted = store.append_batch(batch).unwrap();
        let offsets: Vec<i64> = persisted.iter().map(|m| m.physical_offset).collect();
        assert!(
            offsets.iter().all(|offset| *offset >= 0),
            "batch offsets must be stamped: {offsets:?}"
        );
        assert!(
            offsets.windows(2).all(|pair| pair[0] < pair[1]),
            "batch offsets must increase: {offsets:?}"
        );
        drop(store);
        let reopened = BrokerStore::open(&dir, 1).unwrap();
        let (messages, _, _) = reopened.read("batchphys", 0, 0, 10).unwrap();
        let recovered: Vec<i64> = messages.iter().map(|m| m.physical_offset).collect();
        assert_eq!(recovered, offsets);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn timestamp_queries_and_physical_lookup() {
        let store = BrokerStore::new(1);
        for (index, timestamp) in [1_000i64, 2_000, 3_000].iter().enumerate() {
            let mut msg = sample("tsq", 0);
            msg.msg_id = format!("TSQ-{index}");
            msg.store_timestamp = *timestamp;
            store.append(msg).unwrap();
        }
        // GET_EARLIEST_MSG_STORETIME (32)
        assert_eq!(store.earliest_store_time("tsq", 0), 1_000);
        assert_eq!(store.earliest_store_time("missing", 0), -1);
        // SEARCH_OFFSET_BY_TIMESTAMP (29)
        assert_eq!(store.offset_by_timestamp("tsq", 0, 500), 0);
        assert_eq!(store.offset_by_timestamp("tsq", 0, 1_000), 0);
        assert_eq!(store.offset_by_timestamp("tsq", 0, 2_000), 1);
        assert_eq!(store.offset_by_timestamp("tsq", 0, 2_500), 2);
        assert_eq!(store.offset_by_timestamp("tsq", 0, 9_000), 3);
        // Negative timestamps mean "current max offset".
        assert_eq!(store.offset_by_timestamp("tsq", 0, -1), 3);
        assert_eq!(store.offset_by_timestamp("missing", 0, 100), 0);

        // VIEW_MESSAGE_BY_ID (33) resolves a physical offset.
        let by_msg_id = store.find_by_msg_id("TSQ-1").unwrap();
        let by_physical = store.find_by_physical(by_msg_id.physical_offset).unwrap();
        assert_eq!(by_physical.msg_id, "TSQ-1");
        assert!(store.find_by_physical(-42).is_none());
    }

    #[test]
    fn rocketmq_format_uses_index_directory() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-rocketmq-index-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open_sharded_with_group_segment_opts_format(
            &dir,
            1,
            1,
            false,
            1024 * 1024,
            true,
            true,
            false,
            mq_store::RecordFormat::RocketMq,
        )
        .unwrap();
        let mut msg = sample("idx", 0);
        msg.msg_id = "RIDX-1".into();
        store.append(msg).unwrap();
        store.sync().unwrap();
        assert!(
            dir.join("index").join("00000000000000000000").exists(),
            "RocketMQ keeps index files under index/"
        );
        assert!(!dir.join("indexfile").exists());
        assert!(
            dir.join("cq")
                .join("idx")
                .join("0")
                .join("00000000000000000000")
                .exists(),
            "CQ uses byte-offset naming"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rocketmq_format_migrates_legacy_index_file() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-index-migrate-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            let mut msg = sample("idx", 0);
            msg.msg_id = "LEGACY-IDX-1".into();
            store.append(msg).unwrap();
            store.sync().unwrap();
        }
        assert!(dir.join("indexfile").exists());
        let store = BrokerStore::open_sharded_with_group_segment_opts_format(
            &dir,
            1,
            1,
            false,
            1024 * 1024,
            true,
            true,
            false,
            mq_store::RecordFormat::RocketMq,
        )
        .unwrap();
        assert!(dir.join("index").join("00000000000000000000").exists());
        assert!(!dir.join("indexfile").exists());
        // NOTE: switching --commitlog-format on an existing store does not
        // convert the commitlog records (MQR1 vs RocketMQ framing), so message
        // recovery across the switch needs the migration tool planned for M3.5.
        // Only the index-file relocation is asserted here.
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replica_resumes_from_announced_position() {
        use std::io::Read;
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-replica-resume-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
        let mut offsets = Vec::new();
        for seq in 0..5 {
            let mut msg = sample("replay", 0);
            msg.msg_id = format!("replay-{seq}");
            offsets.push(store.append(msg).unwrap().physical_offset);
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::clone(&store);
        let handle = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serving.add_replica(stream);
        });
        let mut client = std::net::TcpStream::connect(addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        // Announce the third message's offset: replay must start there.
        std::io::Write::write_all(&mut client, &(offsets[2] as u64).to_be_bytes()).unwrap();
        let mut ids = Vec::new();
        loop {
            let mut len = [0u8; 4];
            if client.read_exact(&mut len).is_err() {
                break;
            }
            let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
            if client.read_exact(&mut payload).is_err() {
                break;
            }
            let (msg, _) = mq_protocol::message::StoredMessage::decode(&payload).unwrap();
            ids.push(msg.msg_id);
        }
        assert_eq!(
            ids,
            vec![
                "replay-2".to_string(),
                "replay-3".to_string(),
                "replay-4".to_string()
            ],
            "master replays only messages at/after the announced offset"
        );
        drop(client);
        let _ = handle.join();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quorum_tracks_acked_offsets() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-replica-quorum-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
        store.set_sync_replicate(true, 2_000);
        store.set_replica_quorum(1);
        store
            .replica_ack_slots
            .lock()
            .unwrap()
            .push(Arc::new(AtomicI64::new(0)));
        let acked = Arc::clone(&store);
        let mut first = sample("quorum", 0);
        first.msg_id = "quorum-0".into();
        assert!(store.append(first).is_ok(), "offset 0 needs no ack");
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            // No ack frame is sent: a covering offset alone must satisfy quorum.
            acked.replica_ack_slots.lock().unwrap()[0].store(i64::MAX, Ordering::Relaxed);
        });
        let mut msg = sample("quorum", 0);
        msg.msg_id = "quorum-1".into();
        assert!(store.append(msg).is_ok(), "covered offset satisfies quorum");
        assert_eq!(store.acked_replicas(i64::MAX), 1);

        // Quorum 2 cannot be met by one replica, so the append must time out.
        store.set_sync_replicate(true, 100);
        store.set_replica_quorum(2);
        let mut msg = sample("quorum", 0);
        msg.msg_id = "quorum-2".into();
        assert!(
            store.append(msg).is_err(),
            "quorum above the attached replica count times out"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retention_trims_commitlog_and_persists_base() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retain-trim-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open_sharded_with_group_segment(&dir, 1, 1, false, 64).unwrap();
        let mut physical = Vec::new();
        for i in 0..10 {
            let mut msg = sample("trim", 0);
            msg.msg_id = format!("TRIM-{i}");
            physical.push(store.append(msg).unwrap().physical_offset);
        }
        let before = store.commitlog_bytes();
        assert_eq!(store.retain(5, 0, 0).unwrap(), 5);
        assert!(store.commitlog_bytes() < before);
        drop(store);
        let reopened = BrokerStore::open_sharded_with_group_segment(&dir, 1, 1, false, 64).unwrap();
        assert_eq!(reopened.min_offset("trim", 0), 5);
        let (msgs, start, len) = reopened.read("trim", 0, 0, 10).unwrap();
        assert_eq!((start, len, msgs.len()), (5, 10, 5));
        assert_eq!(msgs[0].queue_offset, 5);
        let offsets: Vec<_> = msgs.iter().map(|m| m.physical_offset).collect();
        assert_eq!(offsets, physical[5..]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_appends_are_consistent() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-concurrent-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(BrokerStore::open(&dir, 8).unwrap());
        let mut handles = Vec::new();
        for t in 0..8i32 {
            let store = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for i in 0..100 {
                    let mut msg = sample("conc", t);
                    msg.msg_id = format!("T{t}-{i}");
                    store.append(msg).unwrap();
                }
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(store.append_count.load(Ordering::Relaxed), 800);
        for q in 0..8i32 {
            let (msgs, start, len) = store.read("conc", q, 0, 1000).unwrap();
            assert_eq!((start, len, msgs.len()), (0, 100, 100));
            for (i, msg) in msgs.iter().enumerate() {
                assert_eq!(msg.queue_offset, i as i64);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_and_read_offsets() {
        let store = BrokerStore::new(8);
        let mut a = sample("orders", 1);
        a.msg_id = "A".into();
        let mut b = sample("orders", 1);
        b.msg_id = "B".into();
        let a = store.append(a).unwrap();
        let b = store.append(b).unwrap();
        assert_eq!(a.queue_offset, 0);
        assert_eq!(b.queue_offset, 1);
        let (msgs, next, max) = store.read("orders", 1, 0, 10).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(next, 0);
        assert_eq!(max, 2);
    }

    #[test]
    fn metadata_logs_compact_on_open() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-compact-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            for i in 0..50 {
                store.update_offset("g1", "orders", 0, i);
            }
        }
        let segment = dir.join("offsets").join("00000000000000000000");
        let before = std::fs::metadata(&segment).unwrap().len();
        let store = BrokerStore::open(&dir, 1).unwrap();
        let after = std::fs::metadata(&segment).unwrap().len();
        assert!(after < before, "offsets not compacted: {before} -> {after}");
        assert_eq!(store.query_offset("g1", "orders", 0), 49);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn offsets_survive_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-offsets-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 1).unwrap();
            store.update_offset("g1", "orders", 0, 5);
        }
        let store = BrokerStore::open(&dir, 1).unwrap();
        assert_eq!(store.query_offset("g1", "orders", 0), 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn offsets_are_per_group() {
        let store = BrokerStore::new(8);
        store.update_offset("g1", "orders", 0, 5);
        assert_eq!(store.query_offset("g1", "orders", 0), 5);
        assert_eq!(store.query_offset("g2", "orders", 0), 0);
    }

    #[test]
    fn uncommitted_offset_is_distinguishable_from_zero() {
        let store = BrokerStore::new(8);
        // Never committed: the Remoting handler must answer QUERY_NOT_FOUND (22)
        // rather than SUCCESS+0, otherwise new consumers replay history.
        assert_eq!(store.try_query_offset("fresh", "orders", 0), None);
        store.update_offset("committed", "orders", 0, 0);
        assert_eq!(store.try_query_offset("committed", "orders", 0), Some(0));
        store.update_offset("committed", "orders", 0, 7);
        assert_eq!(store.try_query_offset("committed", "orders", 0), Some(7));
        assert_eq!(store.try_query_offset("committed", "orders", 1), None);
    }

    #[test]
    fn exact_commitlog_compaction_keeps_survivors_readable() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-compact-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = BrokerStore::open(&dir, 8).unwrap();
        for index in 0..4 {
            let mut msg = sample("compact", 0);
            msg.msg_id = format!("c{index}");
            store.append(msg).unwrap();
        }
        store.retain(1, 0, 0).unwrap();
        store.compact_commitlogs_exact().unwrap();
        store.repair_cq_force().unwrap();
        let (msgs, _, _) = store.read("compact", 0, 0, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        let path = dir.join("commitlog-0").join("00000000000000000000");
        assert!(std::fs::metadata(path).unwrap().len() < 4096);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn group_writer_commitlog_compaction_keeps_survivors() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-compact-group-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = BrokerStore::open_sharded_with_group(&dir, 8, 1, true).unwrap();
        for index in 0..4 {
            let mut msg = sample("compactg", 0);
            msg.msg_id = format!("g{index}");
            store.append(msg).unwrap();
        }
        store.retain(1, 0, 0).unwrap();
        store.compact_now().unwrap();
        let (msgs, _, _) = store.read("compactg", 0, 0, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        let path = dir.join("commitlog-0").join("00000000000000000000");
        assert!(std::fs::metadata(path).unwrap().len() < 4096);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_msg_id_is_idempotent_after_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-reopen-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            store.append(sample("orders", 0)).unwrap();
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        store.append(sample("orders", 0)).unwrap();
        let (msgs, _, max) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(max, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_msg_id_is_idempotent() {
        let store = BrokerStore::new(8);
        let a = store.append(sample("orders", 0)).unwrap();
        let b = store.append(sample("orders", 0)).unwrap();
        assert_eq!(a.queue_offset, b.queue_offset);
        let (msgs, _, max) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(max, 1);
    }

    #[test]
    fn consumer_registry_tracks_unregister() {
        let store = BrokerStore::new(8);
        store.register_consumer("g", "client-1");
        store.register_consumer("g", "client-2");
        assert_eq!(store.consumer_ids("g").len(), 2);
        store.unregister_client("client-1");
        assert_eq!(store.consumer_ids("g"), vec!["client-2".to_string()]);
    }

    #[test]
    fn persistent_store_reopens_and_replays_binary_records() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-persist-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            store.append(sample("orders", 1)).unwrap();
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        let (msgs, _, max) = store.read("orders", 1, 0, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(max, 1);
        assert_eq!(&msgs[0].body[..], b"hello");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delay_wal_survives_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-delay-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let due = mq_common::now_ms() + 60_000;
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            store.schedule_delay(sample("orders", 1), due);
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        let due_msgs = store.due_delayed(due + 1);
        assert_eq!(due_msgs.len(), 1);
        assert_eq!(due_msgs[0].topic, "orders");
        assert!(store.due_delayed(due + 2).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retry_counts_survive_reopen() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-retry-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            assert_eq!(store.next_retry_times("origin-1", 0), 1);
            assert_eq!(store.next_retry_times("origin-1", 0), 2);
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        assert_eq!(store.next_retry_times("origin-1", 0), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn half_wal_survives_reopen_and_expires() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-half-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let msg = sample("orders", 0);
        let tx_id = msg.msg_id.clone();
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            store.prepare_half(msg).unwrap();
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        assert!(store.find_half(&tx_id, &tx_id).is_some());
        let expired = store.expire_half(0);
        assert_eq!(expired, vec![tx_id]);
        let (msgs, _, _) = store.read("orders", 0, 0, 10).unwrap();
        assert!(msgs.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn async_index_log_recovers_after_restart() {
        let _guard = ASYNC_INDEX_TEST_LOCK.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-async-index-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open_sharded_with_group_segment_opts(
            &dir,
            8,
            1,
            false,
            64 * 1024 * 1024,
            true,
            true,
            true,
        )
        .unwrap();
        let mut first = sample("async-recover", 0);
        first.msg_id = "ASYNC1".into();
        let mut second = sample("async-recover", 0);
        second.msg_id = "ASYNC2".into();
        let out = store.append_batch(vec![first, second]).unwrap();
        assert_eq!(out.len(), 2);
        drop(store);
        std::thread::sleep(std::time::Duration::from_millis(200));
        let reopened = BrokerStore::open_sharded_with_group_segment_opts(
            &dir,
            8,
            1,
            false,
            64 * 1024 * 1024,
            true,
            true,
            false,
        )
        .unwrap();
        for id in ["ASYNC1", "ASYNC2"] {
            let msg = reopened.message_by_id(id).expect("message recovered");
            assert_eq!(msg.msg_id, id);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn coalesced_batches_return_per_batch_results() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-coalesce-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64 * 1024).unwrap();
        let (tx1, rx1) = std::sync::mpsc::sync_channel(1);
        let (tx2, rx2) = std::sync::mpsc::sync_channel(1);
        let mut first = vec![sample("coalesce", 0), sample("coalesce", 0)];
        first[0].msg_id = "C1".into();
        first[1].msg_id = "C2".into();
        let mut second = vec![sample("coalesce", 0)];
        second[0].msg_id = "C3".into();
        append_batches(&mut log, vec![(first, tx1), (second, tx2)]);
        let first = rx1.recv().unwrap();
        let second = rx2.recv().unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(second.len(), 1);
        assert!(
            first[0].as_ref().unwrap().0.physical_offset
                < first[1].as_ref().unwrap().0.physical_offset
        );
        assert!(
            first[1].as_ref().unwrap().0.physical_offset
                < second[0].as_ref().unwrap().0.physical_offset
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn half_message_is_written_to_internal_topic_and_committed_to_original() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-half-topic-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = BrokerStore::open(&dir, 8).unwrap();
        let mut msg = sample("orders", 0);
        msg.msg_id = "HALF-TOPIC-1".into();
        let tx = msg.msg_id.clone();
        store.prepare_half(msg).unwrap();
        let (half, _, _) = store.read(mq_txn::HALF_TOPIC, 0, 0, 10).unwrap();
        assert_eq!(half.len(), 1);
        assert_eq!(
            mq_protocol::message::property_value(&half[0].properties, "REAL_TOPIC").as_deref(),
            Some("orders")
        );
        let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
        assert!(visible.is_empty());
        store.commit_half(&tx, &tx).unwrap();
        let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(store.op_count(), 1);
        assert!(store.is_op_done("HALF-TOPIC-1"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn committed_half_survives_reopen_without_duplicate() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-half-commit-reopen-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            let mut msg = sample("orders", 0);
            msg.msg_id = "HALF-REOPEN-1".into();
            let tx = msg.msg_id.clone();
            store.prepare_half(msg).unwrap();
            store.commit_half(&tx, &tx).unwrap();
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].msg_id, "HALF-REOPEN-1");
        assert!(store.is_op_done("HALF-REOPEN-1"));
        assert_eq!(store.pending_half_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn op_log_records_commit_and_rollback() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-op-{}-{}",
            std::process::id(),
            mq_common::now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let store = BrokerStore::open(&dir, 8).unwrap();
            let mut commit = sample("orders", 0);
            commit.msg_id = "OP-COMMIT".into();
            let tx = commit.msg_id.clone();
            store.prepare_half(commit).unwrap();
            store.commit_half(&tx, &tx).unwrap();

            let mut rollback = sample("orders", 0);
            rollback.msg_id = "OP-ROLLBACK".into();
            let tx = rollback.msg_id.clone();
            store.prepare_half(rollback).unwrap();
            assert!(store.rollback_half(&tx, &tx));
            assert_eq!(store.op_count(), 2);
            assert_eq!(store.op_topic_count(), 2);
        }
        let store = BrokerStore::open(&dir, 8).unwrap();
        assert_eq!(store.op_count(), 2);
        assert!(store.is_op_done("OP-COMMIT"));
        assert!(store.is_op_done("OP-ROLLBACK"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod lite_subscription_tests {
    use super::BrokerStore;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn lite_subscription_actions() {
        let dir = temp_dir("lite-subs");
        let store = BrokerStore::open(&dir, 1).unwrap();
        let topics = |list: &[&str]| {
            list.iter()
                .map(|topic| topic.to_string())
                .collect::<Vec<_>>()
        };

        assert_eq!(
            store.sync_lite_subscription("g", "bind", "PARTIAL_ADD", &topics(&["a", "b"])),
            2
        );
        assert_eq!(
            store.sync_lite_subscription("g", "bind", "PARTIAL_ADD", &topics(&["b", "c"])),
            3
        );
        assert_eq!(
            store.lite_subscriptions("g", "bind"),
            vec!["a".to_string(), "b".to_string(), "c".to_string()]
        );

        assert_eq!(
            store.sync_lite_subscription("g", "bind", "PARTIAL_REMOVE", &topics(&["b"])),
            2
        );
        assert_eq!(
            store.lite_subscriptions("g", "bind"),
            vec!["a".to_string(), "c".to_string()]
        );

        assert_eq!(
            store.sync_lite_subscription("g", "bind", "COMPLETE_ADD", &topics(&["z"])),
            1
        );
        assert_eq!(store.lite_subscriptions("g", "bind"), vec!["z".to_string()]);

        assert_eq!(
            store.sync_lite_subscription("g", "bind", "COMPLETE_REMOVE", &[]),
            0
        );
        assert!(store.lite_subscriptions("g", "bind").is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod lazy_rocketmq_cq_tests {
    use super::*;

    #[test]
    fn lazy_seeds_preallocated_rocketmq_consumequeue() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-cq-lazy-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let queue_dir = dir.join("consumequeue").join("RealTopic").join("0");
        std::fs::create_dir_all(&queue_dir).unwrap();
        let mut data = vec![0u8; 6_000_000];
        for index in 0..2usize {
            let base = index * 20;
            data[base..base + 8].copy_from_slice(&((index as i64 + 1) * 392).to_be_bytes());
            data[base + 8..base + 12].copy_from_slice(&196i32.to_be_bytes());
        }
        std::fs::write(queue_dir.join("00000000000000000000"), &data).unwrap();

        let store = BrokerStore::open_lazy_with_options(
            &dir,
            1,
            1,
            false,
            256 * 1024 * 1024,
            false,
            false,
            false,
            mq_store::RecordFormat::RocketMq,
        )
        .expect("lazy open");
        assert_eq!(store.topic_names(), vec!["RealTopic".to_string()]);
        assert_eq!(store.max_offset("RealTopic", 0), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
