//! Raft-backed replication for broker messages (docs/25).
//! Broker 消息复制的 Raft 实现（见 docs/25）。
//!
//! `MessageRaft` wraps openraft with a file-backed log and snapshots. Client
//! writes are encoded as `MessageCommand` (single or batch); the state machine
//! applies them to the broker store. Log writes support group-commit fsync and an
//! optional interval-flush mode, and RPC connections are pooled per peer/kind.
//! `MessageRaft` 基于 openraft，使用文件日志与快照；客户端写入编码为
//! `MessageCommand`（单条/批量），由状态机 apply 到 broker store。日志写入支持
//! 组提交 fsync 与可选间隔刷盘模式，RPC 连接按 peer/请求类型复用。

use futures::TryStreamExt;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::entry::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::errors::RPCError;
use openraft::network::RPCOption;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendEntriesResponse;
use openraft::raft::AppendResult;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::storage::EntryResponder;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft::type_config::alias::LogIdOf;
use openraft::type_config::alias::SnapshotMetaOf;
use openraft::type_config::alias::SnapshotOf;
use openraft::type_config::alias::StoredMembershipOf;
use openraft::type_config::alias::VoteOf;
use openraft::OptionalSend;
use openraft::RaftNetworkFactory;
use openraft::RaftNetworkV2;
use openraft_memstore::ClientRequest;
use openraft_memstore::ClientResponse;
use openraft_memstore::MemLogStore;
use openraft_memstore::TypeConfig;
use serde::Deserialize;
use serde::Serialize;
use std::collections::HashMap;
use std::io;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

pub mod disk;
pub use disk::inspect_log;
pub use disk::DiskLogStore;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageCommand {
    pub topic: String,
    pub queue_id: i32,
    pub msg_id: String,
    pub body: Vec<u8>,
    pub properties: String,
    #[serde(default)]
    pub deliver_at_ms: Option<u64>,
    #[serde(default)]
    pub tx_id: Option<String>,
    #[serde(default)]
    pub tx_kind: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RaftCommand {
    Batch { messages: Vec<MessageCommand> },
    Single(MessageCommand),
}

const COMMAND_PREFIX: &str = "B64:";

fn encode_command(command: &RaftCommand) -> Result<String, String> {
    use base64::Engine;
    let mut payload = Vec::new();
    match command {
        RaftCommand::Batch { messages } => {
            payload.push(0u8);
            payload.extend(bincode::serialize(messages).map_err(|e| e.to_string())?);
        }
        RaftCommand::Single(message) => {
            payload.push(1u8);
            payload.extend(bincode::serialize(message).map_err(|e| e.to_string())?);
        }
    }
    Ok(format!(
        "{COMMAND_PREFIX}{}",
        base64::engine::general_purpose::STANDARD.encode(payload)
    ))
}

fn decode_command(status: &str) -> Option<RaftCommand> {
    use base64::Engine;
    if let Some(encoded) = status.strip_prefix(COMMAND_PREFIX) {
        let payload = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        match payload.first()? {
            0 => Some(RaftCommand::Batch {
                messages: bincode::deserialize(&payload[1..]).ok()?,
            }),
            1 => Some(RaftCommand::Single(
                bincode::deserialize(&payload[1..]).ok()?,
            )),
            _ => None,
        }
    } else {
        serde_json::from_str(status).ok()
    }
}

pub type Messages = Arc<RwLock<Vec<MessageCommand>>>;
pub type Raft = Arc<openraft::Raft<TypeConfig, MessageSM>>;
pub type Applier = Arc<dyn Fn(MessageCommand) + Send + Sync>;
pub type BatchApplier = Arc<dyn Fn(Vec<MessageCommand>) + Send + Sync>;
type CurrentSnapshot = Arc<RwLock<Option<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>>>>;

#[derive(Clone)]
pub struct MessageSM {
    messages: Messages,
    applier: Option<Applier>,
    batch_applier: Option<BatchApplier>,
    applied: Arc<RwLock<Option<LogIdOf<TypeConfig>>>>,
    membership: Arc<RwLock<StoredMembershipOf<TypeConfig>>>,
    current: CurrentSnapshot,
    snapshot_path: Option<Arc<PathBuf>>,
    delta_path: Option<Arc<PathBuf>>,
    meta_path: Option<Arc<PathBuf>>,
    snapshot_base_count: Arc<std::sync::atomic::AtomicUsize>,
    applied_path: Option<Arc<PathBuf>>,
    applied_persist_ms: Arc<std::sync::atomic::AtomicU64>,
    total_hint: Arc<std::sync::atomic::AtomicUsize>,
    state_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Serialize, Deserialize)]
struct SnapshotMetaFile {
    applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    base_count: usize,
    total: usize,
}

#[derive(Serialize, Deserialize)]
struct SnapshotFile {
    messages: Vec<MessageCommand>,
    #[serde(default)]
    total_messages: usize,
    applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
}

#[derive(Serialize, Deserialize)]
struct SnapshotBody {
    messages: Vec<MessageCommand>,
    total_messages: usize,
}

#[derive(Serialize, Deserialize)]
struct AppliedFile {
    #[serde(default)]
    applied: Option<LogIdOf<TypeConfig>>,
    #[serde(default)]
    total: usize,
}

const SNAPSHOT_TAIL_MESSAGES: usize = 1000;
/// Bound the in-memory diagnostic/replay tail; the broker's CommitLog is the
/// durable source of truth, so this does not drop committed data.
const MAX_TRACKED_MESSAGES: usize = 50_000;

async fn trim_tracked_messages(messages: &Messages) {
    let mut messages = messages.write().await;
    if messages.len() > MAX_TRACKED_MESSAGES {
        let drop = messages.len() - MAX_TRACKED_MESSAGES;
        messages.drain(..drop);
    }
}

impl Default for MessageSM {
    fn default() -> Self {
        Self {
            messages: Arc::new(RwLock::new(Vec::new())),
            applier: None,
            batch_applier: None,
            applied: Arc::new(RwLock::new(None)),
            membership: Arc::new(RwLock::new(StoredMembershipOf::<TypeConfig>::default())),
            current: Arc::new(RwLock::new(None)),
            snapshot_path: None,
            delta_path: None,
            meta_path: None,
            snapshot_base_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            applied_path: None,
            applied_persist_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            total_hint: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            state_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }
}

impl MessageSM {
    pub fn new() -> (Self, Messages) {
        let messages = Arc::new(RwLock::new(Vec::new()));
        (
            Self {
                messages: Arc::clone(&messages),
                ..Default::default()
            },
            messages,
        )
    }

    pub fn new_with_applier(applier: Applier) -> (Self, Messages) {
        let messages = Arc::new(RwLock::new(Vec::new()));
        (
            Self {
                messages: Arc::clone(&messages),
                applier: Some(applier),
                ..Default::default()
            },
            messages,
        )
    }

    pub fn total_hint(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        Arc::clone(&self.total_hint)
    }

    pub fn new_with_applier_and_snapshot(
        applier: Applier,
        snapshot_path: impl Into<PathBuf>,
    ) -> (Self, Messages) {
        let path = snapshot_path.into();
        let applied_path = path.with_extension("applied");
        let delta_path = path.with_extension("snapshot.delta");
        let meta_path = path.with_extension("snapshot.meta");
        let loaded = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<SnapshotFile>(&bytes).ok());
        let meta_loaded = std::fs::read(&meta_path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<SnapshotMetaFile>(&bytes).ok());
        let delta_loaded: Vec<MessageCommand> = if meta_loaded.is_some() {
            std::fs::read(&delta_path)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Vec<MessageCommand>>(&bytes).ok())
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let applied_file: Option<AppliedFile> = if loaded.is_some() {
            std::fs::read(&applied_path).ok().and_then(|bytes| {
                let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
                if value.get("applied").is_some() {
                    serde_json::from_value::<AppliedFile>(value).ok()
                } else {
                    let applied =
                        serde_json::from_value::<Option<LogIdOf<TypeConfig>>>(value).ok()?;
                    Some(AppliedFile { applied, total: 0 })
                }
            })
        } else {
            None
        };
        let applied_loaded = applied_file.as_ref().and_then(|file| file.applied);
        let applied_total = applied_file.as_ref().map(|file| file.total).unwrap_or(0);
        let (messages, applied_value, membership, base_count) = match loaded {
            Some(snapshot) => {
                let SnapshotFile {
                    messages: mut base_messages,
                    total_messages: base_count,
                    applied: base_applied,
                    membership: base_membership,
                } = snapshot;
                let is_full_base = base_messages.len() == base_count;
                if is_full_base {
                    base_messages.extend(delta_loaded);
                }
                let meta = meta_loaded.clone();
                (
                    Arc::new(RwLock::new(base_messages)),
                    meta.as_ref()
                        .and_then(|m| m.applied)
                        .or(applied_loaded)
                        .or(base_applied),
                    Arc::new(RwLock::new(
                        meta.map(|m| m.membership).unwrap_or(base_membership),
                    )),
                    base_count,
                )
            }
            None => (
                Arc::new(RwLock::new(Vec::new())),
                applied_loaded,
                Arc::new(RwLock::new(StoredMembershipOf::<TypeConfig>::default())),
                0,
            ),
        };
        let applied = Arc::new(RwLock::new(applied_value));
        (
            Self {
                messages: Arc::clone(&messages),
                applier: Some(applier),
                batch_applier: None,
                applied,
                membership,
                current: Arc::new(RwLock::new(None)),
                snapshot_path: Some(Arc::new(path)),
                delta_path: Some(Arc::new(delta_path)),
                meta_path: Some(Arc::new(meta_path)),
                snapshot_base_count: Arc::new(std::sync::atomic::AtomicUsize::new(base_count)),
                applied_path: Some(Arc::new(applied_path)),
                applied_persist_ms: Arc::new(std::sync::atomic::AtomicU64::new(0)),
                total_hint: Arc::new(std::sync::atomic::AtomicUsize::new(
                    base_count.max(applied_total),
                )),
                state_lock: Arc::new(tokio::sync::Mutex::new(())),
            },
            messages,
        )
    }

    pub fn new_with_appliers_and_snapshot(
        applier: Applier,
        batch_applier: BatchApplier,
        snapshot_path: impl Into<PathBuf>,
    ) -> (Self, Messages) {
        let (mut sm, messages) = Self::new_with_applier_and_snapshot(applier, snapshot_path);
        sm.batch_applier = Some(batch_applier);
        (sm, messages)
    }

    fn persist_applied(&self, log_id: Option<LogIdOf<TypeConfig>>, force: bool) {
        let Some(path) = &self.applied_path else {
            return;
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let last = self
            .applied_persist_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !force && log_id.is_none() && now.saturating_sub(last) < 500 {
            return;
        }
        self.applied_persist_ms
            .store(now, std::sync::atomic::Ordering::Relaxed);
        let Ok(bytes) = serde_json::to_vec(&AppliedFile {
            applied: log_id,
            total: self.total_hint.load(std::sync::atomic::Ordering::Relaxed),
        }) else {
            return;
        };
        let tmp = path.with_extension("applied.tmp");
        if std::fs::write(&tmp, bytes).is_ok() {
            let _ = std::fs::rename(&tmp, &**path);
        }
    }

    fn persist_snapshot(
        &self,
        messages: &[MessageCommand],
        total_messages: usize,
        applied: Option<LogIdOf<TypeConfig>>,
        membership: &StoredMembershipOf<TypeConfig>,
    ) {
        let Some(path) = &self.snapshot_path else {
            return;
        };
        let file = SnapshotFile {
            messages: messages.to_vec(),
            total_messages,
            applied,
            membership: membership.clone(),
        };
        let Ok(bytes) = serde_json::to_vec(&file) else {
            return;
        };
        let tmp = path.with_extension("tmp");
        match std::fs::write(&tmp, bytes) {
            Ok(()) => {
                if let Err(err) = std::fs::rename(&tmp, &**path) {
                    tracing::warn!(%err, path = %path.display(), "raft snapshot rename failed");
                } else {
                    tracing::info!(
                        path = %path.display(),
                        messages = messages.len(),
                        total_messages,
                        "raft snapshot persisted"
                    );
                }
            }
            Err(err) => {
                tracing::warn!(%err, path = %path.display(), "raft snapshot write failed");
            }
        }
    }

    fn persist_delta(
        &self,
        delta: &[MessageCommand],
        applied: Option<LogIdOf<TypeConfig>>,
        membership: &StoredMembershipOf<TypeConfig>,
        base_count: usize,
        total: usize,
    ) {
        let (Some(delta_path), Some(meta_path)) = (&self.delta_path, &self.meta_path) else {
            return;
        };
        let Ok(delta_bytes) = serde_json::to_vec(delta) else {
            return;
        };
        let meta = SnapshotMetaFile {
            applied,
            membership: membership.clone(),
            base_count,
            total,
        };
        let Ok(meta_bytes) = serde_json::to_vec(&meta) else {
            return;
        };
        if std::fs::write(&**delta_path, delta_bytes).is_ok() {
            let _ = std::fs::write(&**meta_path, meta_bytes);
        }
    }

    fn clear_delta(&self) {
        if let Some(path) = &self.delta_path {
            let _ = std::fs::remove_file(&**path);
        }
        if let Some(path) = &self.meta_path {
            let _ = std::fs::remove_file(&**path);
        }
    }
}

impl RaftStateMachine<TypeConfig> for MessageSM {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        Ok((
            *self.applied.read().await,
            self.membership.read().await.clone(),
        ))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut last_applied = None;
        while let Some((entry, responder)) = entries.try_next().await? {
            let _guard = self.state_lock.lock().await;
            *self.applied.write().await = Some(entry.log_id);
            last_applied = Some(entry.log_id);
            let response = match entry.payload {
                EntryPayload::Blank => ClientResponse(None),
                EntryPayload::Normal(ref data) => {
                    if let Some(cmd) = decode_command(&data.status) {
                        match cmd {
                            RaftCommand::Batch { messages } => {
                                if let Some(batch_applier) = &self.batch_applier {
                                    batch_applier(messages.clone());
                                } else {
                                    for message in &messages {
                                        if let Some(applier) = &self.applier {
                                            applier(message.clone());
                                        }
                                    }
                                }
                                let count = messages.len();
                                self.total_hint
                                    .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
                                self.messages.write().await.extend(messages);
                                trim_tracked_messages(&self.messages).await;
                            }
                            RaftCommand::Single(message) => {
                                if let Some(applier) = &self.applier {
                                    applier(message.clone());
                                }
                                self.total_hint
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                self.messages.write().await.push(message);
                                trim_tracked_messages(&self.messages).await;
                            }
                        }
                    }
                    ClientResponse(None)
                }
                EntryPayload::Membership(ref mem) => {
                    *self.membership.write().await =
                        StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), mem.clone());
                    ClientResponse(None)
                }
            };
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        // Persist the applied marker once per applied batch: writing it per entry
        // turned every Raft commit into an extra create+rename syscall pair.
        if let Some(log_id) = last_applied {
            self.persist_applied(Some(log_id), false);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let _guard = self.state_lock.lock().await;
        let body = snapshot.into_inner();
        let current_body = body.clone();
        let (restored, total) = match serde_json::from_slice::<SnapshotBody>(&body) {
            Ok(body) => (body.messages, body.total_messages),
            Err(_) => (
                serde_json::from_slice::<Vec<MessageCommand>>(&body)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?,
                0,
            ),
        };
        *self.messages.write().await = restored.clone();
        self.total_hint.store(
            total.max(restored.len()),
            std::sync::atomic::Ordering::Relaxed,
        );
        *self.applied.write().await = meta.last_log_id;
        self.persist_applied(meta.last_log_id, true);
        *self.membership.write().await = meta.last_membership.clone();
        self.persist_snapshot(
            &restored,
            restored.len(),
            meta.last_log_id,
            &meta.last_membership,
        );
        self.snapshot_base_count
            .store(restored.len(), std::sync::atomic::Ordering::Relaxed);
        self.clear_delta();
        // Make the installed snapshot visible to the next full_snapshot call
        // (a node that just caught up must be able to relay it onwards).
        *self.current.write().await = Some(openraft::storage::Snapshot {
            meta: meta.clone(),
            snapshot: Cursor::new(current_body),
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        Ok(self.current.read().await.clone())
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MessageSM {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Self::SnapshotData>, io::Error> {
        let _guard = self.state_lock.lock().await;
        let all = self.messages.read().await;
        let total = self
            .total_hint
            .load(std::sync::atomic::Ordering::Relaxed)
            .max(all.len());
        let full = std::env::var("MQ_SNAPSHOT_FULL").as_deref() == Ok("1");
        let messages: Vec<_> = if full {
            all.clone()
        } else {
            all.iter()
                .rev()
                .take(SNAPSHOT_TAIL_MESSAGES)
                .rev()
                .cloned()
                .collect()
        };
        let body = serde_json::to_vec(&SnapshotBody {
            messages: messages.clone(),
            total_messages: total,
        })
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: *self.applied.read().await,
            last_membership: self.membership.read().await.clone(),
        };
        let snapshot = SnapshotOf::<TypeConfig, Self::SnapshotData> {
            meta,
            snapshot: Cursor::new(body),
        };
        *self.current.write().await = Some(snapshot.clone());
        let applied = *self.applied.read().await;
        let membership = self.membership.read().await.clone();
        if full {
            let base = self
                .snapshot_base_count
                .load(std::sync::atomic::Ordering::Relaxed);
            let should_rebase = base == 0 || total < base || total - base >= 1000;
            if should_rebase {
                self.persist_snapshot(&all, total, applied, &membership);
                self.snapshot_base_count
                    .store(total, std::sync::atomic::Ordering::Relaxed);
                self.clear_delta();
            } else if total > base {
                let delta = all[base..].to_vec();
                self.persist_delta(&delta, applied, &membership, base, total);
            }
        } else {
            self.persist_snapshot(&messages, total, applied, &membership);
            self.snapshot_base_count
                .store(total, std::sync::atomic::Ordering::Relaxed);
            self.clear_delta();
        }
        Ok(snapshot)
    }
}

/// Whole-snapshot transfer payload (v2 `full_snapshot` sends it in one RPC).
#[derive(Serialize, Deserialize)]
struct SnapshotRpc {
    vote: VoteOf<TypeConfig>,
    meta: SnapshotMetaOf<TypeConfig>,
    data: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
enum RpcRequest {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    Forward(ClientRequest),
    Snapshot(SnapshotRpc),
}

#[derive(Serialize, Deserialize)]
enum RpcResponse {
    Append(AppendEntriesResponse<TypeConfig>),
    Vote(VoteResponse<TypeConfig>),
    Forward(Result<(), String>),
    Snapshot(Result<SnapshotResponse<TypeConfig>, String>),
}

const RPC_MAGIC: &[u8; 4] = b"MQB1";
const RPC_MAGIC_LZ4: &[u8; 4] = b"MQB2";
const RPC_COMPRESS_MIN: usize = 4096;

fn encode_rpc<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    if std::env::var("MQ_RAFT_RPC_JSON").as_deref() == Ok("1") {
        return serde_json::to_vec(value).map_err(|e| e.to_string());
    }
    let body = bincode::serialize(value).map_err(|e| e.to_string())?;
    let compression_enabled = std::env::var("MQ_RAFT_RPC_LZ4").as_deref() == Ok("1");
    if compression_enabled && body.len() >= RPC_COMPRESS_MIN {
        let compressed = lz4_flex::compress_prepend_size(&body);
        if compressed.len() < body.len() {
            let mut out = Vec::with_capacity(compressed.len() + 4);
            out.extend_from_slice(RPC_MAGIC_LZ4);
            out.extend_from_slice(&compressed);
            return Ok(out);
        }
    }
    let mut out = Vec::with_capacity(body.len() + 4);
    out.extend_from_slice(RPC_MAGIC);
    out.extend_from_slice(&body);
    Ok(out)
}

fn decode_rpc<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    if let Some(rest) = bytes.strip_prefix(RPC_MAGIC_LZ4) {
        let body = lz4_flex::decompress_size_prepended(rest).map_err(|e| e.to_string())?;
        return bincode::deserialize(&body).map_err(|e| e.to_string());
    }
    if let Some(rest) = bytes.strip_prefix(RPC_MAGIC) {
        return bincode::deserialize(rest).map_err(|e| e.to_string());
    }
    serde_json::from_slice(bytes).map_err(|e| e.to_string())
}

#[derive(Clone)]
struct NetworkFactory {
    peers: Arc<std::sync::RwLock<HashMap<u64, String>>>,
}

struct NetworkClient {
    addr: String,
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = NetworkClient;

    async fn new_client(&mut self, target: u64, _node: &()) -> Self::Network {
        NetworkClient {
            addr: self
                .peers
                .read()
                .unwrap()
                .get(&target)
                .cloned()
                .unwrap_or_default(),
        }
    }
}

impl RaftNetworkV2<TypeConfig> for NetworkClient {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let prev = rpc.prev_log_id;
        let last = rpc.entries.last().map(|e| e.log_id()).or(rpc.prev_log_id);
        let resp = self
            .call(&RpcRequest::Append(rpc))
            .await
            .map_err(unreachable)?;
        match resp {
            RpcResponse::Append(resp) => Ok(resp.into_append_result(prev, last)),
            _ => Err(unreachable("unexpected append response")),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let resp = self
            .call(&RpcRequest::Vote(rpc))
            .await
            .map_err(unreachable)?;
        match resp {
            RpcResponse::Vote(resp) => Ok(resp),
            _ => Err(unreachable("unexpected vote response")),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        mut snapshot: SnapshotOf<TypeConfig, Self::SnapshotData>,
        _cancel: impl std::future::Future<Output = openraft::errors::ReplicationClosed>
            + OptionalSend
            + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, openraft::errors::StreamingError<TypeConfig>> {
        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut snapshot.snapshot, &mut data).map_err(|err| {
            openraft::errors::StreamingError::Unreachable(
                openraft::errors::Unreachable::from_string(format!("read local snapshot: {err}")),
            )
        })?;
        let request = RpcRequest::Snapshot(SnapshotRpc {
            vote,
            meta: snapshot.meta,
            data,
        });
        let resp = self.call(&request).await.map_err(|err| {
            openraft::errors::StreamingError::Unreachable(
                openraft::errors::Unreachable::from_string(format!("snapshot rpc: {err}")),
            )
        })?;
        match resp {
            RpcResponse::Snapshot(Ok(response)) => Ok(response),
            RpcResponse::Snapshot(Err(err)) => Err(openraft::errors::StreamingError::Unreachable(
                openraft::errors::Unreachable::from_string(format!(
                    "install snapshot rejected: {err}"
                )),
            )),
            _ => Err(openraft::errors::StreamingError::Unreachable(
                openraft::errors::Unreachable::from_string("unexpected snapshot response"),
            )),
        }
    }
}

impl NetworkClient {
    /// Reuse one pooled connection per `<peer, request-kind>`: appends and
    /// control RPCs (votes/heartbeats) use separate keys so a slow append cannot
    /// head-of-line block an election. On a broken stream the call retries with a
    /// fresh connection.
    async fn call(&self, req: &RpcRequest) -> Result<RpcResponse, String> {
        let payload = encode_rpc(req)?;
        let kind = match req {
            RpcRequest::Append(_) => "append",
            RpcRequest::Vote(_) => "vote",
            _ => "other",
        };
        let key = format!("{}|{}", self.addr, kind);
        for attempt in 0..2 {
            let mut stream = if attempt == 0 {
                take_stream(&key)
            } else {
                None
            };
            if stream.is_none() {
                let connect_started = std::time::Instant::now();
                let new_stream = TcpStream::connect(&self.addr)
                    .await
                    .map_err(|e| format!("connect {}: {e}", self.addr))?;
                RPC_CONNECT_US.fetch_add(
                    connect_started.elapsed().as_micros() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                let _ = new_stream.set_nodelay(true);
                stream = Some(new_stream);
            }
            let mut stream = stream.expect("stream checked out or connected");
            let exchange_started = std::time::Instant::now();
            let result = call_with_timeout(&mut stream, &payload).await;
            RPC_EXCHANGE_US.fetch_add(
                exchange_started.elapsed().as_micros() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            match result {
                Ok(response) => {
                    put_stream(key, stream);
                    return Ok(response);
                }
                Err(_) if attempt == 0 => continue,
                Err(err) => return Err(err),
            }
        }
        Err("raft rpc failed".to_string())
    }
}

async fn call_with_timeout(stream: &mut TcpStream, payload: &[u8]) -> Result<RpcResponse, String> {
    match tokio::time::timeout(rpc_timeout(), exchange(stream, payload)).await {
        Ok(result) => result,
        Err(_) => Err("raft rpc timeout".to_string()),
    }
}

fn rpc_timeout() -> Duration {
    static TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        let millis = std::env::var("MQ_RAFT_RPC_TIMEOUT_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|value| *value > 0)
            .unwrap_or(5_000);
        Duration::from_millis(millis)
    })
}

static RPC_CONNECT_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RPC_EXCHANGE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub fn rpc_stats() -> (u64, u64) {
    (
        RPC_CONNECT_US.load(std::sync::atomic::Ordering::Relaxed),
        RPC_EXCHANGE_US.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Idle raft RPC connections keyed by `<addr>|<kind>`. A stream is checked out
/// for the duration of one request and returned afterwards, so a busy follower
/// reuses its connection instead of paying a TCP handshake per AppendEntries
/// (measured ~0.3 ms per RPC on loopback).
static RPC_POOL: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, tokio::net::TcpStream>>,
> = std::sync::OnceLock::new();

fn pool() -> &'static std::sync::Mutex<std::collections::HashMap<String, tokio::net::TcpStream>> {
    RPC_POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn take_stream(key: &str) -> Option<tokio::net::TcpStream> {
    pool().lock().ok()?.remove(key)
}

fn put_stream(key: String, stream: tokio::net::TcpStream) {
    if let Ok(mut pool) = pool().lock() {
        // Bound the pool so a burst of targets cannot leak descriptors.
        if pool.len() < 64 {
            pool.insert(key, stream);
        }
    }
}

async fn exchange(stream: &mut TcpStream, payload: &[u8]) -> Result<RpcResponse, String> {
    stream
        .write_all(&(payload.len() as u32).to_be_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stream.write_all(payload).await.map_err(|e| e.to_string())?;
    let mut len = [0u8; 4];
    stream
        .read_exact(&mut len)
        .await
        .map_err(|e| e.to_string())?;
    let mut buf = vec![0u8; u32::from_be_bytes(len) as usize];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| e.to_string())?;
    decode_rpc(&buf).map_err(|e| e.to_string())
}

fn unreachable(msg: impl ToString) -> RPCError<TypeConfig> {
    RPCError::Unreachable(openraft::errors::Unreachable::from_string(msg.to_string()))
}

async fn serve(listener: TcpListener, raft: Raft) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let raft = Arc::clone(&raft);
        tokio::spawn(async move {
            let _ = handle(stream, raft).await;
        });
    }
}

async fn handle(mut stream: TcpStream, raft: Raft) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    loop {
        let mut len = [0u8; 4];
        match stream.read_exact(&mut len).await {
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        }
        let mut buf = vec![0u8; u32::from_be_bytes(len) as usize];
        stream.read_exact(&mut buf).await?;
        let req: RpcRequest = decode_rpc(&buf)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let resp = match req {
            RpcRequest::Append(req) => match raft.append_entries(req).await {
                Ok(result) => RpcResponse::Append(AppendEntriesResponse::from(result)),
                Err(e) => return Err(std::io::Error::other(e.to_string())),
            },
            RpcRequest::Vote(req) => match raft.vote(req).await {
                Ok(v) => RpcResponse::Vote(v),
                Err(e) => return Err(std::io::Error::other(e.to_string())),
            },
            RpcRequest::Forward(req) => RpcResponse::Forward(
                raft.client_write(req)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
            ),
            RpcRequest::Snapshot(req) => {
                let snapshot = openraft::storage::Snapshot {
                    meta: req.meta,
                    snapshot: Cursor::new(req.data),
                };
                RpcResponse::Snapshot(
                    raft.install_full_snapshot(req.vote, snapshot)
                        .await
                        .map_err(|e| e.to_string()),
                )
            }
        };
        let payload = encode_rpc(&resp)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await?;
        stream.write_all(&payload).await?;
    }
}

/// Raft node that replicates [`MessageCommand`] writes into the broker store.
/// 将 [`MessageCommand`] 写入复制到 broker store 的 Raft 节点。
pub struct MessageRaft {
    node_id: u64,
    raft: Raft,
    messages: Messages,
    peers: Arc<std::sync::RwLock<HashMap<u64, String>>>,
    total_messages: Arc<std::sync::atomic::AtomicUsize>,
}

impl MessageRaft {
    pub async fn start(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sm, messages) = MessageSM::new();
        Self::start_with_sm(node_id, listen, peers, sm, messages, true, None).await
    }

    pub async fn start_with_applier(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
        applier: Applier,
        initialize: bool,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sm, messages) = MessageSM::new_with_applier(applier);
        Self::start_with_sm(node_id, listen, peers, sm, messages, initialize, None).await
    }

    pub async fn start_persistent(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
        applier: Applier,
        initialize: bool,
        log_path: impl AsRef<std::path::Path>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sm, messages) = MessageSM::new_with_applier(applier);
        Self::start_with_sm(
            node_id,
            listen,
            peers,
            sm,
            messages,
            initialize,
            Some(log_path.as_ref().to_path_buf()),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_appliers_snapshot(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
        applier: Applier,
        batch_applier: BatchApplier,
        initialize: bool,
        log_path: impl AsRef<std::path::Path>,
        snapshot_path: impl Into<PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sm, messages) =
            MessageSM::new_with_appliers_and_snapshot(applier, batch_applier, snapshot_path);
        Self::start_with_sm(
            node_id,
            listen,
            peers,
            sm,
            messages,
            initialize,
            Some(log_path.as_ref().to_path_buf()),
        )
        .await
    }

    pub async fn start_with_applier_snapshot(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
        applier: Applier,
        initialize: bool,
        log_path: impl AsRef<std::path::Path>,
        snapshot_path: impl Into<PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (sm, messages) = MessageSM::new_with_applier_and_snapshot(applier, snapshot_path);
        Self::start_with_sm(
            node_id,
            listen,
            peers,
            sm,
            messages,
            initialize,
            Some(log_path.as_ref().to_path_buf()),
        )
        .await
    }

    async fn start_with_sm(
        node_id: u64,
        listen: &str,
        peers: Vec<(u64, String)>,
        sm: MessageSM,
        messages: Messages,
        initialize: bool,
        log_path: Option<std::path::PathBuf>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let listener = TcpListener::bind(listen).await?;
        let peer_map = Arc::new(std::sync::RwLock::new(
            peers.iter().cloned().collect::<HashMap<u64, String>>(),
        ));
        let env_ms = |name: &str, default: u64| {
            std::env::var(name)
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        };
        // Failover latency is dominated by the election window: 300/1500/3000 ms
        // cut client-visible failures during a leader kill by about 4x versus the
        // previous 1000/5000/10000 defaults, while staying well above the 300 ms
        // loopback heartbeat. Override with the MQ_RAFT_*_MS variables.
        let heartbeat = env_ms("MQ_RAFT_HEARTBEAT_MS", 300);
        let election_min = env_ms("MQ_RAFT_ELECTION_MIN_MS", 1_500).max(heartbeat * 2);
        let election_max = env_ms("MQ_RAFT_ELECTION_MAX_MS", 3_000).max(election_min + 1_000);
        let config = Arc::new(
            openraft::Config {
                cluster_name: "mq-rust-raft".into(),
                heartbeat_interval: heartbeat,
                election_timeout_min: election_min,
                election_timeout_max: election_max,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(50000),
                max_in_snapshot_log_to_keep: env_ms(
                    "MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP",
                    1_000_000,
                ),
                max_payload_entries: env_ms("MQ_RAFT_MAX_PAYLOAD_ENTRIES", 32),
                purge_batch_size: 16,
                ..Default::default()
            }
            .validate()?,
        );
        let total_messages = sm.total_hint();
        let raft = if let Some(path) = log_path {
            let log_store = DiskLogStore::open(path).await?;
            Arc::new(
                openraft::Raft::new(
                    node_id,
                    config,
                    NetworkFactory {
                        peers: Arc::clone(&peer_map),
                    },
                    log_store,
                    sm,
                )
                .await?,
            )
        } else {
            let log_store = Arc::new(MemLogStore::new(Default::default()));
            Arc::new(
                openraft::Raft::new(
                    node_id,
                    config,
                    NetworkFactory {
                        peers: Arc::clone(&peer_map),
                    },
                    log_store,
                    sm,
                )
                .await?,
            )
        };
        tokio::spawn(serve(listener, Arc::clone(&raft)));
        let mut members = std::collections::BTreeMap::new();
        for (id, _) in &peers {
            members.insert(*id, ());
        }
        if initialize {
            let _ = raft.initialize(members).await;
        }
        // Periodic snapshot lets openraft purge the on-disk log. Opt-in via
        // `MQ_RAFT_SNAPSHOT_INTERVAL_SECS` because snapshots can add IO peaks.
        let snapshot_secs = std::env::var("MQ_RAFT_SNAPSHOT_INTERVAL_SECS")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if snapshot_secs > 0 {
            let compact = Arc::clone(&raft);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(snapshot_secs));
                interval.tick().await;
                loop {
                    interval.tick().await;
                    if !compact.is_leader() {
                        continue;
                    }
                    match compact.trigger().snapshot().await {
                        Ok(_) => {
                            tracing::info!("raft snapshot triggered");
                        }
                        Err(err) => {
                            tracing::warn!(%err, "raft snapshot trigger failed");
                        }
                    }
                }
            });
        }
        Ok(Self {
            node_id,
            raft,
            messages,
            peers: peer_map,
            total_messages,
        })
    }

    pub fn is_leader(&self) -> bool {
        self.raft.is_leader()
    }

    pub fn leader(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub fn last_applied(&self) -> Option<u64> {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|id| id.index())
    }

    pub fn last_log_index(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().last_log_index
    }

    pub fn total_messages(&self) -> usize {
        self.total_messages
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn members(&self) -> Vec<u64> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let mut members: Vec<u64> = metrics.membership_config.membership().voter_ids().collect();
        members.sort_unstable();
        members
    }

    pub async fn snapshot_now(&self) -> Result<(), String> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| e.to_string())
    }

    /// Purge raft logs up to `upto` that are already covered by a snapshot.
    /// Used by tests and by operators forcing a lagging replica to catch up
    /// through snapshot transfer.
    pub async fn purge_log_upto(&self, upto: u64) -> Result<(), String> {
        self.raft
            .trigger()
            .purge_log(upto)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn add_node(&self, node_id: u64, addr: String) -> Result<(), String> {
        self.peers.write().unwrap().insert(node_id, addr);
        self.raft
            .add_learner(node_id, (), true)
            .await
            .map_err(|e| e.to_string())?;
        let mut voters: std::collections::BTreeSet<u64> =
            self.peers.read().unwrap().keys().copied().collect();
        voters.insert(node_id);
        let mut last = None;
        for _ in 0..100 {
            match self.raft.change_membership(voters.clone(), false).await {
                Ok(_) => return Ok(()),
                Err(err) if err.to_string().contains("membership change is blocked") => {
                    last = Some(err.to_string());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => return Err(err.to_string()),
            }
        }
        Err(last.unwrap_or_else(|| "membership change timed out".into()))
    }

    pub async fn remove_node(&self, node_id: u64) -> Result<(), String> {
        let mut voters = std::collections::BTreeSet::new();
        for id in self.peers.read().unwrap().keys().copied() {
            if id != node_id {
                voters.insert(id);
            }
        }
        let mut last = None;
        for _ in 0..100 {
            match self
                .raft
                .change_membership(
                    openraft::ChangeMembers::ReplaceAllVoters(voters.clone()),
                    false,
                )
                .await
            {
                Ok(_) => {
                    self.peers.write().unwrap().remove(&node_id);
                    return Ok(());
                }
                Err(err) if err.to_string().contains("membership change is blocked") => {
                    last = Some(err.to_string());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => return Err(err.to_string()),
            }
        }
        Err(last.unwrap_or_else(|| "membership change timed out".into()))
    }

    pub async fn wait_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            if self.raft.is_leader() {
                return Some(self.node_id);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        None
    }

    /// Append one command through Raft and wait until it is committed.
    /// 追加一条命令并等待其提交（仅 leader 可写；非 leader 返回错误）。
    pub async fn write(&self, cmd: MessageCommand) -> Result<(), String> {
        let req = ClientRequest {
            client: cmd.msg_id.clone(),
            serial: 1,
            status: encode_command(&RaftCommand::Single(cmd))?,
        };
        self.client_write_or_forward(req).await
    }

    /// Append a batch of commands as one Raft entry and wait for commit.
    /// 将一批命令作为单个 Raft 条目追加并等待提交。
    pub async fn write_batch(&self, messages: Vec<MessageCommand>) -> Result<(), String> {
        let client = messages
            .first()
            .map(|m| m.msg_id.clone())
            .unwrap_or_else(|| "batch".into());
        let req = ClientRequest {
            client,
            serial: 1,
            status: encode_command(&RaftCommand::Batch { messages })?,
        };
        self.client_write_or_forward(req).await
    }

    async fn client_write_or_forward(&self, req: ClientRequest) -> Result<(), String> {
        for attempt in 0..20 {
            let result = self.raft.client_write(req.clone()).await;
            match result {
                Ok(_) => return Ok(()),
                Err(err) => {
                    if let openraft::error::RaftError::APIError(
                        openraft::error::ClientWriteError::ForwardToLeader(forward),
                    ) = &err
                    {
                        if let Some(leader) = forward.leader_id {
                            return self.forward_write(leader, req).await;
                        }
                        // Leader is temporarily unknown during an election:
                        // wait for the next heartbeat before giving up.
                        if attempt < 19 {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    }
                    return Err(err.to_string());
                }
            }
        }
        Err("leader unavailable".to_string())
    }

    async fn forward_write(&self, leader: u64, req: ClientRequest) -> Result<(), String> {
        let addr = self
            .peers
            .read()
            .unwrap()
            .get(&leader)
            .cloned()
            .ok_or_else(|| format!("missing leader addr {leader}"))?;
        let client = NetworkClient { addr };
        match client.call(&RpcRequest::Forward(req)).await? {
            RpcResponse::Forward(result) => result,
            _ => Err("unexpected forward response".into()),
        }
    }

    pub async fn messages(&self) -> Vec<MessageCommand> {
        self.messages.read().await.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static SNAPSHOT_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn rpc_compression_roundtrip() {
        std::env::set_var("MQ_RAFT_RPC_LZ4", "1");
        let value = vec![7u8; 20_000];
        let bytes = encode_rpc(&value).unwrap();
        std::env::remove_var("MQ_RAFT_RPC_LZ4");
        assert!(bytes.starts_with(RPC_MAGIC_LZ4));
        assert!(bytes.len() < 20_000);
        let decoded: Vec<u8> = decode_rpc(&bytes).unwrap();
        assert_eq!(decoded, value);
    }

    async fn free_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    }

    #[test]
    fn command_base64_roundtrip() {
        let command = RaftCommand::Single(MessageCommand {
            topic: "t".into(),
            queue_id: 0,
            msg_id: "m".into(),
            body: vec![1, 2, 3],
            properties: String::new(),
            deliver_at_ms: None,
            tx_id: None,
            tx_kind: None,
        });
        let encoded = encode_command(&command).unwrap();
        assert!(encoded.starts_with(COMMAND_PREFIX));
        assert!(decode_command(&encoded).is_some());
    }

    #[test]
    fn tracked_messages_are_bounded() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let messages: Messages = Arc::new(RwLock::new(
                (0..MAX_TRACKED_MESSAGES + 10)
                    .map(|index| MessageCommand {
                        topic: "t".into(),
                        queue_id: 0,
                        msg_id: format!("m{index}"),
                        body: Vec::new(),
                        properties: String::new(),
                        deliver_at_ms: None,
                        tx_id: None,
                        tx_kind: None,
                    })
                    .collect(),
            ));
            trim_tracked_messages(&messages).await;
            let guard = messages.read().await;
            assert_eq!(guard.len(), MAX_TRACKED_MESSAGES);
            assert_eq!(guard.first().unwrap().msg_id, "m10");
        });
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn snapshot_full_mode_keeps_all_messages() {
        let _env_lock = SNAPSHOT_ENV_LOCK.lock().unwrap();
        let path =
            std::env::temp_dir().join(format!("mq-raft-snapshot-full-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        std::env::set_var("MQ_SNAPSHOT_FULL", "1");
        let applier: Applier = Arc::new(|_| {});
        let (mut sm, messages) = MessageSM::new_with_applier_and_snapshot(applier.clone(), &path);
        {
            let mut guard = messages.write().await;
            for index in 0..1500 {
                guard.push(MessageCommand {
                    topic: "snap".into(),
                    queue_id: 0,
                    msg_id: format!("f{index}"),
                    body: b"x".to_vec(),
                    properties: String::new(),
                    deliver_at_ms: None,
                    tx_id: None,
                    tx_kind: None,
                });
            }
        }
        sm.build_snapshot().await.unwrap();
        drop(sm);
        let (_sm2, messages2) = MessageSM::new_with_applier_and_snapshot(applier, &path);
        assert_eq!(messages2.read().await.len(), 1500);
        std::env::remove_var("MQ_SNAPSHOT_FULL");
        let _ = std::fs::remove_file(&path);
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn snapshot_full_delta_merges_on_reopen() {
        let _env_lock = SNAPSHOT_ENV_LOCK.lock().unwrap();
        std::env::set_var("MQ_SNAPSHOT_FULL", "1");
        let path = std::env::temp_dir().join(format!(
            "mq-raft-snapshot-delta-{}.json",
            std::process::id()
        ));
        for suffix in ["", ".snapshot.delta", ".snapshot.meta"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
        }
        let applier: Applier = Arc::new(|_| {});
        let (mut sm, messages) = MessageSM::new_with_applier_and_snapshot(applier.clone(), &path);
        {
            let mut guard = messages.write().await;
            for index in 0..1500 {
                guard.push(MessageCommand {
                    topic: "snapd".into(),
                    queue_id: 0,
                    msg_id: format!("b{index}"),
                    body: b"x".to_vec(),
                    properties: String::new(),
                    deliver_at_ms: None,
                    tx_id: None,
                    tx_kind: None,
                });
            }
        }
        sm.build_snapshot().await.unwrap();
        {
            let mut guard = messages.write().await;
            for index in 0..50 {
                guard.push(MessageCommand {
                    topic: "snapd".into(),
                    queue_id: 0,
                    msg_id: format!("d{index}"),
                    body: b"y".to_vec(),
                    properties: String::new(),
                    deliver_at_ms: None,
                    tx_id: None,
                    tx_kind: None,
                });
            }
        }
        sm.build_snapshot().await.unwrap();
        assert!(path.with_extension("snapshot.delta").exists());
        drop(sm);
        let (_sm2, messages2) = MessageSM::new_with_applier_and_snapshot(applier, &path);
        assert_eq!(messages2.read().await.len(), 1550);
        std::env::remove_var("MQ_SNAPSHOT_FULL");
        for suffix in ["", ".snapshot.delta", ".snapshot.meta"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), suffix));
        }
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn snapshot_tail_is_bounded() {
        let _env_lock = SNAPSHOT_ENV_LOCK.lock().unwrap();
        let path =
            std::env::temp_dir().join(format!("mq-raft-snapshot-tail-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let applier: Applier = Arc::new(|_| {});
        let (mut sm, messages) = MessageSM::new_with_applier_and_snapshot(applier.clone(), &path);
        {
            let mut guard = messages.write().await;
            for index in 0..1500 {
                guard.push(MessageCommand {
                    topic: "snap".into(),
                    queue_id: 0,
                    msg_id: format!("s{index}"),
                    body: b"x".to_vec(),
                    properties: String::new(),
                    deliver_at_ms: None,
                    tx_id: None,
                    tx_kind: None,
                });
            }
        }
        sm.build_snapshot().await.unwrap();
        drop(sm);
        let (_sm2, messages2) = MessageSM::new_with_applier_and_snapshot(applier, &path);
        let restored = messages2.read().await;
        assert_eq!(restored.len(), SNAPSHOT_TAIL_MESSAGES);
        assert_eq!(restored.last().unwrap().msg_id, "s1499");
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn snapshot_survives_reopen() {
        let path =
            std::env::temp_dir().join(format!("mq-raft-snapshot-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let applier: Applier = Arc::new(|_| {});
        let (mut sm, messages) = MessageSM::new_with_applier_and_snapshot(applier.clone(), &path);
        let cmd = MessageCommand {
            topic: "snap".into(),
            queue_id: 0,
            msg_id: "s1".into(),
            body: b"x".to_vec(),
            properties: String::new(),
            deliver_at_ms: None,
            tx_id: None,
            tx_kind: None,
        };
        messages.write().await.push(cmd.clone());
        sm.build_snapshot().await.unwrap();
        drop(sm);
        let (_sm2, messages2) = MessageSM::new_with_applier_and_snapshot(applier, &path);
        assert_eq!(*messages2.read().await, vec![cmd]);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fourth_node_is_added_and_removed() {
        let mut ports = Vec::new();
        for _ in 0..4 {
            ports.push(free_port().await);
        }
        let peers: Vec<(u64, String)> = ports
            .iter()
            .enumerate()
            .map(|(i, p)| ((i + 1) as u64, format!("127.0.0.1:{p}")))
            .collect();
        let base = std::env::temp_dir().join(format!(
            "mq-rust-raft-add-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let mut nodes = Vec::new();
        for (i, port) in ports.iter().enumerate() {
            let id = (i + 1) as u64;
            let applier: Applier = std::sync::Arc::new(|_| {});
            let log = base.join(format!("{id}.log"));
            nodes.push(
                MessageRaft::start_persistent(
                    id,
                    &format!("127.0.0.1:{port}"),
                    peers.clone(),
                    applier,
                    id == 1,
                    log,
                )
                .await
                .unwrap(),
            );
        }
        let mut leader = None;
        for _ in 0..100 {
            for node in &nodes {
                if let Some(id) = node.wait_leader(Duration::from_millis(50)).await {
                    leader = Some(id);
                    break;
                }
            }
            if leader.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let leader_id = leader.expect("leader elected");
        let leader = nodes.iter().find(|node| node.is_leader()).unwrap();
        let addr4 = peers[3].1.clone();
        leader.add_node(4, addr4).await.unwrap();
        assert!(
            leader.members().contains(&4),
            "fourth node is a voter, leader={leader_id}"
        );
        leader.remove_node(4).await.unwrap();
        assert!(
            !leader.members().contains(&4),
            "fourth node removed after shrink"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn lagging_node_catches_up_via_snapshot() {
        let mut ports = Vec::new();
        for _ in 0..3 {
            ports.push(free_port().await);
        }
        let peers: Vec<(u64, String)> = ports
            .iter()
            .enumerate()
            .map(|(i, p)| ((i + 1) as u64, format!("127.0.0.1:{p}")))
            .collect();
        // Start two of the three voters: enough for a quorum, so the third one
        // will be far behind when it eventually starts.
        let mut nodes = Vec::new();
        for (i, port) in ports.iter().enumerate().take(2) {
            nodes.push(
                MessageRaft::start((i + 1) as u64, &format!("127.0.0.1:{port}"), peers.clone())
                    .await
                    .unwrap(),
            );
        }
        let mut leader = None;
        // Elections can take longer when the whole workspace test suite runs in
        // parallel; allow up to 15s instead of 5s.
        for _ in 0..300 {
            if let Some(index) = nodes.iter().position(|node| node.is_leader()) {
                leader = Some(index);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let leader = leader.expect("leader elected");
        let mut commands = Vec::new();
        for seq in 0..5 {
            let command = MessageCommand {
                topic: "snap-test".into(),
                queue_id: 0,
                msg_id: format!("snap-{seq}"),
                body: vec![seq as u8],
                properties: String::new(),
                deliver_at_ms: None,
                tx_id: None,
                tx_kind: None,
            };
            let mut wrote = false;
            for _ in 0..100 {
                if nodes[leader].write(command.clone()).await.is_ok() {
                    wrote = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(wrote, "leader accepted write {seq}");
            commands.push(command);
        }
        tokio::time::sleep(Duration::from_millis(400)).await;

        // Snapshot and purge the log so the late node cannot catch up through
        // AppendEntries and must receive a full snapshot instead.
        let applied = nodes[leader].last_applied().expect("applied index");
        nodes[leader].snapshot_now().await.unwrap();
        nodes[leader].purge_log_upto(applied).await.unwrap();

        let node3 = MessageRaft::start(3, &format!("127.0.0.1:{}", ports[2]), peers.clone())
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let messages = node3.messages().await;
            if messages.len() >= commands.len() {
                assert_eq!(messages, commands, "snapshot restored the messages");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "lagging node did not catch up via snapshot ({} of {} messages)",
                messages.len(),
                commands.len()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_nodes_replicate_message_log() {
        let mut ports = Vec::new();
        for _ in 0..3 {
            ports.push(free_port().await);
        }
        let peers: Vec<(u64, String)> = ports
            .iter()
            .enumerate()
            .map(|(i, p)| ((i + 1) as u64, format!("127.0.0.1:{p}")))
            .collect();
        let mut nodes = Vec::new();
        for (i, port) in ports.iter().enumerate() {
            nodes.push(
                MessageRaft::start((i + 1) as u64, &format!("127.0.0.1:{port}"), peers.clone())
                    .await
                    .unwrap(),
            );
        }
        let mut leader = None;
        for _ in 0..100 {
            for node in &nodes {
                if let Some(id) = node.wait_leader(Duration::from_millis(50)).await {
                    leader = Some(id);
                    break;
                }
            }
            if leader.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let _leader = leader.expect("leader elected");
        let cmd = MessageCommand {
            topic: "raft-test".into(),
            queue_id: 0,
            msg_id: "m1".into(),
            body: b"hello".to_vec(),
            properties: String::new(),
            deliver_at_ms: None,
            tx_id: None,
            tx_kind: None,
        };
        let mut wrote = false;
        for _ in 0..100 {
            let current = nodes.iter().position(|node| node.is_leader());
            if let Some(index) = current {
                if nodes[index].write(cmd.clone()).await.is_ok() {
                    wrote = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(wrote, "leader accepted write");
        tokio::time::sleep(Duration::from_millis(400)).await;
        for node in &nodes {
            assert_eq!(node.messages().await, vec![cmd.clone()]);
        }
    }
}
