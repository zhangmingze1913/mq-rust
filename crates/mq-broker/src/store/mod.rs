//! Broker store orchestration over `mq-store`: topics/queues, CommitLog,
//! ConsumeQueue, indexes, offsets and Raft apply.
//! Broker 存储编排（基于 `mq-store`）：topic/queue、CommitLog、ConsumeQueue、
//! 索引、消费位点与 Raft apply。
//!
//! `BrokerStore` keeps the in-memory topic view, routes appends to the sharded
//! CommitLog writer, maintains CQ/index entries and persists consumer offsets.
//! Startup can replay the CommitLog or, in lazy mode, seed lengths from the CQ
//! files; Raft apply calls the same append/batch paths.
//! `BrokerStore` 维护内存 topic 视图，把追加写入分片 CommitLog，维护 CQ/索引并
//! 持久化消费位点。启动时可回放 CommitLog，或在 lazy 模式下从 CQ 恢复长度；
//! Raft apply 复用同一套 append/批量路径。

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
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicUsize, Ordering};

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

#[derive(Clone, Debug, Default)]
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

impl BrokerStore {
    /// Build an empty topic state with `queue_count` physical queues.
    pub(super) fn empty_topic_state(&self, queue_count: usize) -> TopicState {
        TopicState {
            queues: (0..queue_count)
                .map(|_| RwLock::new(QueueState::default()))
                .collect(),
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OffsetKey {
    group: String,
    topic: String,
    queue_id: i32,
}

type FastStringMap<V> =
    HashMap<String, V, std::hash::BuildHasherDefault<FastMapHasher>>;
type DedupMap = FastStringMap<FastStringMap<(i32, i64)>>;
type CqHandle = Arc<Mutex<ConsumeQueue>>;
type CqMap = RwLock<HashMap<String, HashMap<i32, CqHandle>>>;

enum IndexFileJob {
    One {
        topic: String,
        suffix: String,
        offset: i64,
        timestamp: i64,
    },
    Many {
        entries: Vec<(String, i64, i64)>,
    },
}
static INDEX_FILE_PENDING: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
type DedupGroups = HashMap<usize, Vec<(String, String, (i32, i64))>>;
type IndexDecodePart = (Vec<(String, String, i32, i64)>, usize);
type PhysicalEntries = Vec<(i64, (String, i32, i64))>;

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
static WRITER_BATCH_CALLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static WRITER_BATCH_JOBS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPEND_WRITER_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPEND_REGISTER_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPEND_CQ_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static APPEND_DEDUP_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// (CQ append, dedup insert) time accumulated by single SEND appends.
pub fn append_subphase_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        APPEND_CQ_US.load(Ordering::Relaxed),
        APPEND_DEDUP_US.load(Ordering::Relaxed),
    )
}

/// (batch calls, jobs coalesced) for the commitlog writer.
pub fn writer_batch_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        WRITER_BATCH_CALLS.load(Ordering::Relaxed),
        WRITER_BATCH_JOBS.load(Ordering::Relaxed),
    )
}

/// (time waiting for the writer, time registering) for single SEND appends.
pub fn append_phase_stats() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        APPEND_WRITER_US.load(Ordering::Relaxed),
        APPEND_REGISTER_US.load(Ordering::Relaxed),
    )
}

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

/// Compact binary record for the index log: `0x02`, u16 id length, id, u16
/// topic length, topic, i32 queue, i64 offset. Older stores contain JSON
/// records starting with `{`, which the reader still accepts.
/// Java `String.hashCode()` of a message's TAGS property, as stored in each
/// consume-queue entry by 4.9.8 (`MessageExtBrokerInner.tagsString2tagsCode`).
pub(crate) fn tags_code(properties: &str) -> i64 {
    let tags = mq_protocol::message::property_value_ref(properties, "TAGS").unwrap_or("");
    let mut hash: i32 = 0;
    for unit in tags.encode_utf16() {
        hash = hash.wrapping_mul(31).wrapping_add(unit as i32);
    }
    hash as i64
}

fn encode_index_record(msg_id: &str, topic: &str, queue_id: i32, queue_offset: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 2 + msg_id.len() + 2 + topic.len() + 12);
    encode_index_record_into(msg_id, topic, queue_id, queue_offset, &mut out);
    out
}

fn encode_index_record_into(
    msg_id: &str,
    topic: &str,
    queue_id: i32,
    queue_offset: i64,
    out: &mut Vec<u8>,
) {
    out.clear();
    out.reserve(1 + 2 + msg_id.len() + 2 + topic.len() + 12);
    out.push(0x02);
    out.extend_from_slice(&(msg_id.len() as u16).to_be_bytes());
    out.extend_from_slice(msg_id.as_bytes());
    out.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    out.extend_from_slice(topic.as_bytes());
    out.extend_from_slice(&queue_id.to_be_bytes());
    out.extend_from_slice(&queue_offset.to_be_bytes());
}

fn decode_index_record(payload: &[u8]) -> Option<(String, String, i32, i64)> {
    if matches!(payload.first(), Some(b'{') | Some(b'[')) {
        return serde_json::from_slice(payload).ok();
    }
    if payload.first() != Some(&0x02) || payload.len() < 5 {
        return None;
    }
    let mut cursor = 1usize;
    let id_len = u16::from_be_bytes(payload.get(cursor..cursor + 2)?.try_into().ok()?) as usize;
    cursor += 2;
    let msg_id = std::str::from_utf8(payload.get(cursor..cursor + id_len)?)
        .ok()?
        .to_string();
    cursor += id_len;
    let topic_len = u16::from_be_bytes(payload.get(cursor..cursor + 2)?.try_into().ok()?) as usize;
    cursor += 2;
    let topic = std::str::from_utf8(payload.get(cursor..cursor + topic_len)?)
        .ok()?
        .to_string();
    cursor += topic_len;
    let queue_id = i32::from_be_bytes(payload.get(cursor..cursor + 4)?.try_into().ok()?);
    cursor += 4;
    let queue_offset = i64::from_be_bytes(payload.get(cursor..cursor + 8)?.try_into().ok()?);
    Some((msg_id, topic, queue_id, queue_offset))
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
                use std::sync::atomic::Ordering as AtomicOrdering;
                WRITER_BATCH_CALLS.fetch_add(1, AtomicOrdering::Relaxed);
                WRITER_BATCH_JOBS.fetch_add(jobs.len() as u64, AtomicOrdering::Relaxed);
                let mut messages = Vec::with_capacity(jobs.len());
                let mut replies = Vec::with_capacity(jobs.len());
                for job in jobs {
                    replies.push(job.reply);
                    messages.push(job.msg);
                }
                let results = append_msgs_batch(&mut log, messages);
                for (reply, result) in replies.into_iter().zip(results) {
                    let _ = reply.send(result.map(|(msg, _)| msg));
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
    static FRAME_BUF: std::cell::RefCell<Vec<u8>> = const {
        std::cell::RefCell::new(Vec::new())
    };
    static INDEX_LOG_BUF: std::cell::RefCell<Vec<u8>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

/// Message-id and physical-offset lookups are each sharded independently so
/// concurrent appends and queries do not contend on one global lock.
const INDEX_SHARDS: usize = 16;

/// FNV-1a is used only to pick a map shard (the inner HashMap still uses
/// std's randomly seeded hasher for collision resistance). Replacing SipHash
/// here removes two 64-bit hashes per SEND (by_id and dedup shard selection).
struct FastShardHasher(u64);

impl FastShardHasher {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl std::hash::Hasher for FastShardHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.0;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.0 = hash;
    }
}

/// Process-randomly-seeded FNV-1a for the inner maps of ShardedMap. The shard
/// index only affects lock striping, but the inner map still needs a seed so
/// network-supplied message ids cannot be pre-hashed into collision chains.
struct FastMapHasher {
    hash: u64,
}

impl Default for FastMapHasher {
    fn default() -> Self {
        static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        let seed = *SEED.get_or_init(|| {
            use std::hash::{BuildHasher, Hasher};
            std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish()
        });
        Self {
            hash: seed ^ 0xcbf2_9ce4_8422_2325,
        }
    }
}

impl std::hash::Hasher for FastMapHasher {
    fn finish(&self) -> u64 {
        self.hash
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.hash;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.hash = hash;
    }
}

type ShardedHashMap<K, V> =
    HashMap<K, V, std::hash::BuildHasherDefault<FastMapHasher>>;

struct ShardedMap<K, V> {
    shards: Vec<parking_lot::RwLock<ShardedHashMap<K, V>>>,
}

impl<K, V> Default for ShardedMap<K, V> {
    fn default() -> Self {
        Self {
            shards: (0..INDEX_SHARDS)
                .map(|_| {
                    parking_lot::RwLock::new(ShardedHashMap::with_hasher(Default::default()))
                })
                .collect(),
        }
    }
}

impl<K: std::hash::Hash + Eq + Clone, V: Clone> ShardedMap<K, V> {
    fn shard<Q: std::hash::Hash + ?Sized>(&self, key: &Q) -> usize {
        use std::hash::Hasher;
        let mut hasher = FastShardHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    fn insert(&self, key: K, value: V) -> Option<V> {
        self.shards[self.shard(&key)].write().insert(key, value)
    }

    fn get<Q: std::hash::Hash + Eq + ?Sized>(&self, key: &Q) -> Option<V>
    where
        K: std::borrow::Borrow<Q>,
    {
        self.shards[self.shard(key)].read().get(key).cloned()
    }

    fn contains_key(&self, key: &K) -> bool {
        self.shards[self.shard(key)].read().contains_key(key)
    }

    fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().len())
            .sum()
    }

    fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| shard.read().is_empty())
    }

    fn clear(&self) {
        for shard in &self.shards {
            shard.write().clear();
        }
    }

    fn reserve(&self, additional: usize) {
        let per_shard = additional.div_ceil(self.shards.len());
        for shard in &self.shards {
            shard.write().reserve(per_shard);
        }
    }

    fn capacity(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().capacity())
            .sum()
    }

    fn retain(&self, mut predicate: impl FnMut(&K, &V) -> bool) {
        for shard in &self.shards {
            shard.write().retain(|key, value| predicate(key, value));
        }
    }

    fn replace(&self, source: HashMap<K, V>) {
        self.clear();
        for (key, value) in source {
            self.insert(key, value);
        }
    }

    fn all(&self) -> Vec<(K, V)> {
        let mut out = Vec::new();
        for shard in &self.shards {
            out.extend(
                shard
                    .read()
                    .iter()
                    .map(|(key, value)| ((*key).clone(), value.clone())),
            );
        }
        out
    }
}

#[derive(Default)]
struct MessageIndexMaps {
    by_id: ShardedMap<String, (String, i32, i64)>,
    by_physical: ShardedMap<i64, (String, i32, i64)>,
}

mod admin;
mod append;
mod half;
mod index_keys;
mod offsets;
mod read;
mod replica;
mod subscriptions;

use index_keys::{for_each_index_key, index_capacity, index_keys};

#[cfg(test)]
mod lazy_rocketmq_cq_tests;
#[cfg(test)]
mod lite_subscription_tests;
#[cfg(test)]
mod tests;

/// Broker store: topics/queues, CommitLog, ConsumeQueue, indexes and offsets.
/// Broker 存储：topic/queue 元数据、CommitLog、ConsumeQueue、索引与消费位点。
type LiteClientSubscription = (
    String,
    std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
);
type ClientSubscriptionList = Vec<(String, String)>;
type ClientSubscriptionKey = (String, String);
type ClientSubscriptionMap = HashMap<ClientSubscriptionKey, ClientSubscriptionList>;
type SubscriptionOwners =
    HashMap<(String, String), std::collections::HashSet<String>>;

pub struct BrokerStore {
    topics: RwLock<HashMap<String, Arc<RwLock<TopicState>>>>,
    store_id: u64,
    /// Bumped when a topic is created/deleted so thread-local topic caches
    /// cannot keep using a removed/changed topic Arc.
    topics_generation: AtomicU64,
    /// Per-topic permission bits (R799): 4 = read, 6 = read+write.
    topic_perms: RwLock<HashMap<String, u8>>,
    /// Per-topic 5.5.1 `(readQueueNums, writeQueueNums)`; absent = base default.
    topic_queue_nums: RwLock<HashMap<String, (i32, i32)>>,
    /// Per-topic message type (NORMAL/FIFO/DELAY/TRANSACTION/MIXED), default MIXED.
    topic_message_types: RwLock<HashMap<String, String>>,
    offsets: RwLock<HashMap<OffsetKey, i64>>,
    offset_log: Option<Mutex<CommitLog>>,
    base_queue_nums: i32,
    /// Physical queue count, grown when a topic declares more queues than base.
    physical_queue_nums: AtomicI32,
    next_physical: AtomicI64,
    append_count: AtomicI64,
    retained_dropped: AtomicU64,
    logs: Vec<parking_lot::Mutex<CommitLog>>,
    writer: Option<CommitWriter>,
    shards: usize,
    half_log: Option<Mutex<CommitLog>>,
    op_log: Option<Mutex<CommitLog>>,
    retry_log: Option<Mutex<CommitLog>>,
    delay_log: Option<Mutex<CommitLog>>,
    consumers: RwLock<HashMap<String, HashMap<String, Instant>>>,
    consumer_models: RwLock<HashMap<String, String>>,
    consumer_addrs: RwLock<HashMap<String, String>>,
    /// Remoting clientId -> (language, version) from the command header.
    consumer_meta: RwLock<HashMap<String, (String, String)>>,
    producers: RwLock<HashMap<String, HashMap<String, Instant>>>,
    producer_addrs: RwLock<HashMap<String, String>>,
    extra_groups: RwLock<std::collections::HashSet<String>>,
    /// Subscription-group attributes (`lite.bind.topic`, `consume.enable`, ...),
    /// persisted in admin_meta.
    group_attributes: RwLock<HashMap<String, HashMap<String, String>>>,
    /// Subscription-group topic read forbiddance (`readable=false`), in-memory.
    forbidden: RwLock<HashMap<(String, String), bool>>,
    /// Static-topic queue mappings (`hostedQueues` JSON), persisted in admin_meta.
    static_mappings: RwLock<HashMap<String, serde_json::Value>>,
    half: RwLock<HashMap<String, HalfEntry>>,
    op_done: RwLock<std::collections::HashSet<String>>,
    dedup: Vec<parking_lot::Mutex<DedupMap>>,
    retry_counts: RwLock<HashMap<String, i32>>,
    message_indexes: MessageIndexMaps,
    time_index: parking_lot::RwLock<TimeIndex>,
    index_log: Option<Arc<parking_lot::Mutex<CommitLog>>>,
    index_log_tx: Option<SyncSender<Vec<Vec<u8>>>>,
    index_log_enabled: bool,
    index_file: Option<Arc<parking_lot::Mutex<IndexFile>>>,
    index_file_tx: Option<SyncSender<IndexFileJob>>,

    subscriptions: RwLock<HashMap<(String, String), (String, String)>>,
    /// Lite push consumer subscriptions: (group, bind topic) -> lite topics.
    lite_subscriptions: RwLock<HashMap<(String, String), std::collections::BTreeSet<String>>>,
    /// Per-client lite subscriptions: clientId -> (group, bind topic, lite topics).
    lite_client_subscriptions: RwLock<HashMap<String, LiteClientSubscription>>,
    /// (clientId, group) -> owned (group, topic) subscriptions.
    client_subscriptions: RwLock<ClientSubscriptionMap>,
    /// (group, topic) -> gRPC client ids that declared the subscription.
    client_subscription_owners: RwLock<SubscriptionOwners>,
    delayed: RwLock<HashMap<String, (StoredMessage, i64)>>,
    /// msg ids whose SCHEDULE_TOPIC_XXXX copy must be ignored on recovery.
    schedule_recalled: RwLock<std::collections::HashSet<String>>,
    cq: CqMap,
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

/// Optional RocksDB timer timeline shared by the delayed-message scheduler.
/// 延迟消息调度器共享的可选 RocksDB 时间线。
#[cfg(feature = "rocksdb")]
static TIMER_TIMELINE: std::sync::Mutex<Option<mq_timer::rocks_timeline::RocksTimeline>> =
    std::sync::Mutex::new(None);

/// Open the RocksDB timer timeline at `<root>/timer.rocksdb`.
/// 在 `<root>/timer.rocksdb` 打开 RocksDB 时间线。
#[cfg(feature = "rocksdb")]
pub fn enable_timer_timeline(root: &std::path::Path) -> std::result::Result<(), String> {
    let timeline = mq_timer::rocks_timeline::RocksTimeline::open(&root.join("timer.rocksdb"))?;
    *TIMER_TIMELINE.lock().unwrap() = Some(timeline);
    Ok(())
}

#[cfg(feature = "rocksdb")]
fn timer_timeline_insert(id: &str, due_at_ms: i64) {
    if let Some(timeline) = TIMER_TIMELINE.lock().unwrap().as_ref() {
        let _ = timeline.insert_key(id, due_at_ms);
    }
}

#[cfg(feature = "rocksdb")]
fn timer_timeline_remove(id: &str, due_at_ms: i64) {
    if let Some(timeline) = TIMER_TIMELINE.lock().unwrap().as_ref() {
        let _ = timeline.remove_key(id, due_at_ms);
    }
}

/// Pop due message ids from the RocksDB timeline (feature only).
#[cfg(feature = "rocksdb")]
pub(crate) fn timer_timeline_due(now_ms: i64) -> Option<Vec<String>> {
    let timeline = TIMER_TIMELINE.lock().unwrap();
    let timeline = timeline.as_ref()?;
    let keys = timeline.advance_keys(now_ms).ok()?;
    Some(
        keys.into_iter()
            .filter_map(|key| String::from_utf8(key).ok())
            .collect(),
    )
}

/// Number of pending RocksDB timeline entries (feature only).
#[cfg(feature = "rocksdb")]
pub fn timer_timeline_len() -> usize {
    TIMER_TIMELINE
        .lock()
        .unwrap()
        .as_ref()
        .map(|timeline| timeline.len())
        .unwrap_or(0)
}

impl BrokerStore {
    fn next_store_id() -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    pub fn new(queue_nums: i32) -> Self {
        Self {
            topics: RwLock::new(HashMap::new()),
            store_id: Self::next_store_id(),
            topics_generation: AtomicU64::new(0),
            topic_perms: RwLock::new(HashMap::new()),
            topic_queue_nums: RwLock::new(HashMap::new()),
            topic_message_types: RwLock::new(HashMap::new()),
            offsets: RwLock::new(HashMap::new()),
            offset_log: None,
            base_queue_nums: queue_nums.max(1),
            physical_queue_nums: AtomicI32::new(queue_nums.max(1)),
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
            consumer_meta: RwLock::new(HashMap::new()),
            producers: RwLock::new(HashMap::new()),
            producer_addrs: RwLock::new(HashMap::new()),
            extra_groups: RwLock::new(std::collections::HashSet::new()),
            group_attributes: RwLock::new(HashMap::new()),
            forbidden: RwLock::new(HashMap::new()),
            static_mappings: RwLock::new(HashMap::new()),
            half: RwLock::new(HashMap::new()),
            op_done: RwLock::new(std::collections::HashSet::new()),
            dedup: (0..16).map(|_| parking_lot::Mutex::new(DedupMap::default())).collect(),
            retry_counts: RwLock::new(HashMap::new()),
            message_indexes: MessageIndexMaps::default(),
            time_index: parking_lot::RwLock::new(HashMap::new()),
            index_log: None,
            index_log_tx: None,
            index_log_enabled: true,
            index_file: None,
            index_file_tx: None,

            subscriptions: RwLock::new(HashMap::new()),
            lite_subscriptions: RwLock::new(HashMap::new()),
            lite_client_subscriptions: RwLock::new(HashMap::new()),
            client_subscriptions: RwLock::new(HashMap::new()),
            client_subscription_owners: RwLock::new(HashMap::new()),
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
    /// Drop dangling CQ tail entries whose commitlog offset is outside the
    /// current commitlog length. Used by compaction.
    /// 删除 commitlog 位点越界的 CQ 尾部条目；用于压缩。
    pub fn compact_cq_tail(&self, topic: &str, queue_id: i32) -> mq_common::Result<(u64, u64)> {
        let map = self.cq.read().unwrap();
        let cq = map
            .get(topic)
            .and_then(|queues| queues.get(&queue_id))
            .ok_or_else(|| {
                mq_common::MqError::Store(format!("no consume queue for {topic}@{queue_id}"))
            })?;
        let mut cq = cq.lock().unwrap();
        let before = cq.len();
        let entries = cq.read(0, before.min(1_000_000) as usize)?;
        let shard = (queue_id.rem_euclid(self.shards as i32)) as usize;
        let log_len = self
            .logs
            .get(shard)
            .map(|log| log.lock().len())
            .unwrap_or(0);
        let keep = entries
            .iter()
            .position(|entry| {
                entry.commitlog_offset < 0 || entry.commitlog_offset as u64 >= log_len
            })
            .unwrap_or(entries.len()) as u64;
        if keep < before {
            cq.truncate_to(keep)?;
        }
        Ok((before, cq.len()))
    }

    /// Compact every known consume queue, returning the total removed entries.
    /// 压缩全部已知 ConsumeQueue，返回删除条目总数。
    pub fn compact_all_cqs(&self) -> mq_common::Result<u64> {
        let keys: Vec<(String, i32)> = self
            .cq
            .read()
            .unwrap()
            .iter()
            .flat_map(|(topic, queues)| {
                queues
                    .keys()
                    .map(move |queue_id| (topic.clone(), *queue_id))
            })
            .collect();
        let mut removed = 0u64;
        for (topic, queue_id) in keys {
            let (before, after) = self.compact_cq_tail(&topic, queue_id)?;
            removed += before.saturating_sub(after);
        }
        Ok(removed)
    }

    /// Truncate a queue's consume queue to `keep` entries (compaction/recovery).
    /// 把某个队列的 ConsumeQueue 截断到 `keep` 条（压缩/恢复）。
    pub fn truncate_cq(
        &self,
        topic: &str,
        queue_id: i32,
        keep: u64,
    ) -> mq_common::Result<(u64, u64)> {
        let map = self.cq.read().unwrap();
        let cq = map
            .get(topic)
            .and_then(|queues| queues.get(&queue_id))
            .ok_or_else(|| {
                mq_common::MqError::Store(format!("no consume queue for {topic}@{queue_id}"))
            })?;
        let mut cq = cq.lock().unwrap();
        let before = cq.len();
        cq.truncate_to(keep)?;
        Ok((before, cq.len()))
    }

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
            let lazy = lazy_requested();
            // Each commitlog shard is independent (a queue always maps to one
            // shard), so recovering them sequentially wastes boot time. Open
            // and scan all shards in parallel and merge in shard order, which
            // preserves per-queue ordering.
            let mut opened: Vec<Option<(CommitLog, Vec<StoredMessage>)>> =
                (0..shards).map(|_| None).collect();
            std::thread::scope(|scope| -> Result<()> {
                let mut handles = Vec::with_capacity(shards);
                for i in 0..shards {
                    handles.push(scope.spawn(move || -> Result<(usize, CommitLog, Vec<StoredMessage>)> {
                        let mut log = if lazy {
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
                        let mut records = Vec::new();
                        if !lazy {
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
                        Ok((i, log, records))
                    }));
                }
                for handle in handles {
                    match handle.join() {
                        Ok(Ok((i, log, mut recovered))) => {
                            opened[i] = Some((log, std::mem::take(&mut recovered)));
                        }
                        Ok(Err(err)) => return Err(err),
                        Err(_) => {
                            return Err(MqError::Store("commitlog recovery thread panicked".into()))
                        }
                    }
                }
                Ok(())
            })?;
            for entry in opened.into_iter().flatten() {
                let (log, mut recovered) = entry;
        logs.push(parking_lot::Mutex::new(log));
                records.append(&mut recovered);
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
            store_id: Self::next_store_id(),
            topics_generation: AtomicU64::new(0),
            topic_perms: RwLock::new(HashMap::new()),
            topic_queue_nums: RwLock::new(HashMap::new()),
            topic_message_types: RwLock::new(HashMap::new()),
            offsets: RwLock::new(HashMap::new()),
            offset_log: Some(Mutex::new(offset_log)),
            base_queue_nums: queue_nums.max(1),
            physical_queue_nums: AtomicI32::new(queue_nums.max(1)),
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
            consumer_meta: RwLock::new(HashMap::new()),
            producers: RwLock::new(HashMap::new()),
            producer_addrs: RwLock::new(HashMap::new()),
            extra_groups: RwLock::new(std::collections::HashSet::new()),
            group_attributes: RwLock::new(HashMap::new()),
            forbidden: RwLock::new(HashMap::new()),
            static_mappings: RwLock::new(HashMap::new()),
            half: RwLock::new(HashMap::new()),
            op_done: RwLock::new(std::collections::HashSet::new()),
            dedup: (0..16).map(|_| parking_lot::Mutex::new(DedupMap::default())).collect(),
            retry_counts: RwLock::new(HashMap::new()),
            message_indexes: MessageIndexMaps::default(),
            time_index: parking_lot::RwLock::new(HashMap::new()),
            index_log: Some(Arc::new(parking_lot::Mutex::new(index_log))),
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
                Some(Arc::new(parking_lot::Mutex::new(IndexFile::open_with_capacity(
                    index_path,
                    index_slots,
                    index_entries,
                )?)))
            } else {
                None
            },
            index_file_tx: None,

            subscriptions: RwLock::new(HashMap::new()),
            lite_subscriptions: RwLock::new(HashMap::new()),
            lite_client_subscriptions: RwLock::new(HashMap::new()),
            client_subscriptions: RwLock::new(HashMap::new()),
            client_subscription_owners: RwLock::new(HashMap::new()),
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
        let index_records_total = index_records.len();
        let mut index = std::collections::HashMap::with_capacity(index_records_total);
        let index_records_bad = if index_records_total > 4096 {
            // Index records are independent; decoding them on one thread is a
            // large part of boot for stores with hundreds of thousands of
            // messages.
            let threads = std::thread::available_parallelism()
                .map(|n| n.get().min(8))
                .unwrap_or(4)
                .max(1);
            let chunk = index_records_total.div_ceil(threads);
            let parts: Vec<IndexDecodePart> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for chunk_records in index_records.chunks(chunk) {
                    handles.push(scope.spawn(move || {
                        let mut decoded = Vec::with_capacity(chunk_records.len());
                        let mut bad = 0usize;
                        for payload in chunk_records {
                            match decode_index_record(payload) {
                                Some(entry) => decoded.push(entry),
                                None => bad += 1,
                            }
                        }
                        (decoded, bad)
                    }));
                }
                handles
                    .into_iter()
                    .filter_map(|handle| handle.join().ok())
                    .collect()
            });
            let mut bad = 0usize;
            for (decoded, part_bad) in parts {
                bad += part_bad;
                for (id, topic, queue, offset) in decoded {
                    index.insert(id, (topic, queue, offset));
                }
            }
            bad
        } else {
            let mut bad = 0usize;
            for payload in index_records {
                match decode_index_record(&payload) {
                    Some((id, topic, queue, offset)) => {
                        index.insert(id, (topic, queue, offset));
                    }
                    None => bad += 1,
                }
            }
            bad
        };
        // A clean log (every record decodes and no duplicate ids) already
        // matches the rebuilt map, so rewriting it at boot is pure work.
        let index_log_clean = index_records_bad == 0 && index.len() == index_records_total;
        store.message_indexes.by_id.replace(index);
        let topics: Vec<_> = store.topics.read().unwrap().values().cloned().collect();
        let mut physical = HashMap::new();
        if topics.len() > 1 {
            // Every queue owns a disjoint set of physical offsets, so the map can
            // be built per topic in parallel and merged afterwards.
            let parts: Vec<PhysicalEntries> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(topics.len());
                for topic in topics {
                    handles.push(scope.spawn(move || {
                        let topic = topic.read().unwrap();
                        let mut entries = Vec::new();
                        for queue in &topic.queues {
                            let queue = queue.read().unwrap();
                            for msg in &queue.messages {
                                entries.push((
                                    msg.physical_offset,
                                    (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                                ));
                            }
                        }
                        entries
                    }));
                }
                handles
                    .into_iter()
                    .filter_map(|handle| handle.join().ok())
                    .collect()
            });
            for part in parts {
                physical.extend(part);
            }
        } else {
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
        }
        store.message_indexes.by_physical.replace(physical);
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
        store.compact_metadata_opts(!index_log_clean, true)?;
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
        store.load_topic_queue_nums();
        store.load_admin_meta();
        store.load_abort_marker();
        store.load_schedule_recalled();
        store.repair_cq()?;
        mark("cq-repaired");
        store.recover_delayed_from_schedule();
        #[cfg(feature = "rocksdb")]
        store.rebuild_timer_timeline();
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
                    while let Ok(first) = rx.recv() {
                        let mut payloads = first;
                        let mut messages = 1u64;
                        while payloads.len() < 256 {
                            match rx.try_recv() {
                                Ok(mut more) => {
                                    payloads.append(&mut more);
                                    messages += 1;
                                }
                                Err(_) => break,
                            }
                        }
                        if let Ok(ms) = std::env::var("MQ_INDEX_LOG_DELAY_MS") {
                            if let Ok(ms) = ms.parse::<u64>() {
                                std::thread::sleep(std::time::Duration::from_millis(ms));
                            }
                        }
                        let mut log = log.lock();
                        let _ = log.append_batch(&payloads);
                        INDEX_LOG_PENDING
                            .fetch_sub(messages, std::sync::atomic::Ordering::Relaxed);
                    }
                });
                store.index_log_tx = Some(tx);
            }
            if let Some(index) = store.index_file.as_ref().map(Arc::clone) {
                let (tx, rx) = mpsc::sync_channel::<IndexFileJob>(256);
                std::thread::spawn(move || {
                    while let Ok(first) = rx.recv() {
                        let mut jobs = vec![first];
                        while jobs.len() < 256 {
                            match rx.try_recv() {
                                Ok(job) => jobs.push(job),
                                Err(_) => break,
                            }
                        }
                        let count = jobs.len() as u64;
                        let mut guard = index.lock();
                        for job in jobs {
                            match job {
                                IndexFileJob::One {
                                    topic,
                                    suffix,
                                    offset,
                                    timestamp,
                                } => {
                                    let _ = guard.put_topic_key(&topic, &suffix, offset, timestamp);
                                }
                                IndexFileJob::Many { entries } => {
                                    let _ = guard.put_many(&entries);
                                }
                            }
                        }
                        INDEX_FILE_PENDING
                            .fetch_sub(count, std::sync::atomic::Ordering::Relaxed);
                    }
                });
                store.index_file_tx = Some(tx);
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
        self.topics_generation.fetch_add(1, Ordering::Relaxed);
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
                *self.logs[shard].lock() = reopened;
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

    pub fn commitlog_shards(&self) -> usize {
        self.shards
    }

    pub fn queue_nums(&self) -> i32 {
        self.physical_queue_nums.load(Ordering::Relaxed)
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
        let mut map = self.cq.write().unwrap();
        let queues = map.entry(topic.to_string()).or_default();
        if let std::collections::hash_map::Entry::Vacant(entry) = queues.entry(queue_id) {
            match ConsumeQueue::open_with_segment_naming(&path, segment, self.cq_byte_offset_names)
            {
                Ok(cq) => {
                    entry.insert(Arc::new(Mutex::new(cq)));
                }
                Err(_) => return Ok(false),
            }
        }
        let handle = queues.get(&queue_id).unwrap();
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
                    let indexes = &self.message_indexes;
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
        if let Some(handle) = self
            .cq
            .read()
            .unwrap()
            .get(topic)
            .and_then(|queues| queues.get(&queue_id))
        {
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
            let mut log = self.logs[shard].lock();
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
        let mut queues = Vec::with_capacity(self.queue_nums().max(0) as usize);
        for queue_id in 0..self.queue_nums() {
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
            .map(|log| log.lock().disk_bytes())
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
        self.topics_generation.fetch_add(1, Ordering::Relaxed);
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
                // Cloning every message just to compare lengths dominated boot
                // on healthy stores; only clone when a repair is actually needed.
                let queue_len = {
                    let queue = queue.read().unwrap();
                    queue.messages.len()
                };
                if queue_len == 0 {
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
                let cq_entries = cq.len() as usize;
                if cq_entries == queue_len {
                    continue;
                }
                let queue = queue.read().unwrap();
                if cq_entries < queue_len {
                    // Unclean shutdown can leave the CQ a few entries behind
                    // the in-memory queue. The CQ is append-only and both are in
                    // the same order, so append just the missing tail instead of
                    // truncating and re-encoding the whole queue.
                    tracing::warn!(
                        topic = %topic,
                        queue_id,
                        cq_entries,
                        messages = queue_len,
                        missing = queue_len - cq_entries,
                        "repair consume queue tail"
                    );
                    for msg in queue.messages.iter().skip(cq_entries) {
                        let entry = CqEntry {
                            commitlog_offset: msg.physical_offset,
                            msg_size: msg.encode().len() as i32,
                            tag_hash: tags_code(&msg.properties),
                        };
                        cq.append(entry)?;
                    }
                    continue;
                }
                let messages = queue.messages.clone();
                drop(queue);
                tracing::warn!(
                    topic = %topic,
                    queue_id,
                    cq_entries,
                    messages = queue_len,
                    "repair consume queue rewrite"
                );
                cq.truncate()?;
                for msg in messages {
                    let entry = CqEntry {
                        commitlog_offset: msg.physical_offset,
                        msg_size: msg.encode().len() as i32,
                        tag_hash: tags_code(&msg.properties),
                    };
                    cq.append(entry)?;
                }
            }
        }
        Ok(())
    }

    pub fn compact_metadata(&self) -> Result<()> {
        self.compact_metadata_opts(true, true)
    }

    /// Compact the metadata logs, optionally skipping the index log when the
    /// caller already knows it matches the rebuilt index (boot fast path).
    pub fn compact_metadata_opts(&self, compact_index: bool, compact_offsets: bool) -> Result<()> {
        if compact_index {
            if let Some(log) = &self.index_log {
                let mut log = log.lock();
                log.truncate()?;
                let entries: Vec<_> = self
                    .message_indexes
                    .by_id
                    .all()
                    .into_iter()
                    .map(|(id, (topic, queue, offset))| (id, topic, queue, offset))
                    .collect();
                for entry in entries {
                    let payload = encode_index_record(&entry.0, &entry.1, entry.2, entry.3);
                    log.append(&payload)?;
                }
            }
        }
        if compact_offsets {
            if let Some(log) = &self.offset_log {
                let mut log = log.lock().unwrap();
                log.truncate()?;
                let entries: Vec<_> = self
                    .offsets
                    .read()
                    .unwrap()
                    .iter()
                    .map(|(key, offset)| {
                        (key.group.clone(), key.topic.clone(), key.queue_id, *offset)
                    })
                    .collect();
                for entry in entries {
                    if let Ok(payload) = serde_json::to_vec(&entry) {
                        log.append(&payload)?;
                    }
                }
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

    pub(super) fn wait_index_file_pending(&self) {
        if self.index_file_tx.is_none() {
            return;
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while INDEX_FILE_PENDING.load(Ordering::Acquire) > 0
            && std::time::Instant::now() < deadline
        {
            std::thread::yield_now();
        }
    }

    pub fn sync(&self) -> Result<()> {
        self.wait_index_file_pending();
        if let Some(writer) = &self.writer {
            writer.sync()?;
        } else {
            for log in &self.logs {
                let mut log = log.lock();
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
        for queues in self.cq.read().unwrap().values() {
            for queue in queues.values() {
                queue.lock().unwrap().sync()?;
            }
        }
        if let Some(index) = &self.index_file {
            index.lock().flush()?;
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

fn dedup_shard(topic: &str, msg_id: &str) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = FastShardHasher::new();
    topic.hash(&mut hasher);
    msg_id.hash(&mut hasher);
    (hasher.finish() as usize) % 16
}

impl Drop for BrokerStore {
    fn drop(&mut self) {
        self.wait_index_file_pending();
        // Best-effort flush of write-behind CQ buffers on graceful drop.
        let Ok(map) = self.cq.try_read() else {
            return;
        };
        for queues in map.values() {
            for cq in queues.values() {
                if let Ok(mut cq) = cq.lock() {
                    let _ = cq.flush_pending();
                }
            }
        }
    }
}
