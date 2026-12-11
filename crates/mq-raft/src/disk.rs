//! Durable Raft log store backed by append-only segment files.
//! 基于只追加段文件的持久化 Raft 日志存储。
//!
//! Records are length-prefixed incode; legacy JSONL logs are replayed on open
//! (including membership entries) and rewritten on the next compaction. Appends
//! are persisted with group-commit fsync, or with periodic flushing when
//! MQ_RAFT_FSYNC_INTERVAL_MS is set.
//! 记录使用长度前缀 incode；旧 JSONL 日志在打开时回放（含成员变更）并在下次
//! 压缩时重写。追加采用组提交 fsync；设置 MQ_RAFT_FSYNC_INTERVAL_MS 时改为
//! 周期刷盘。

use std::fmt::Debug;
use std::io::{self, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::LogState;
use openraft::storage::RaftLogReader;
use openraft::storage::RaftLogStorage;
use openraft::Membership;
use openraft::OptionalSend;
use openraft_memstore::MemLogStore;
use openraft_memstore::TypeConfig;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeSet;

static FSYNC_COUNT: AtomicU64 = AtomicU64::new(0);

/// Number of fsync calls issued by the Raft disk log (tests / diagnostics).
pub fn fsync_count() -> u64 {
    FSYNC_COUNT.load(Ordering::Relaxed)
}

/// Raft log durability is on by default; `MQ_RAFT_FSYNC=0` disables it for
/// throughput experiments (at the cost of RPO > 0).
fn fsync_enabled() -> bool {
    std::env::var("MQ_RAFT_FSYNC")
        .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
        .unwrap_or(true)
}

/// Persist the directory entry created by `rename` (Unix only).
fn sync_parent_dir(path: &Path) {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

#[derive(Default, Serialize, Deserialize)]
struct DiskState {
    vote: Option<VoteOf<TypeConfig>>,
    purged: Option<LogIdOf<TypeConfig>>,
    entries: Vec<EntryOf<TypeConfig>>,
}

#[derive(Serialize, Deserialize)]
enum DiskRecord {
    Vote { vote: VoteOf<TypeConfig> },
    Append { entry: EntryOf<TypeConfig> },
    Truncate { last: Option<LogIdOf<TypeConfig>> },
    Purge { id: LogIdOf<TypeConfig> },
}

#[derive(Deserialize)]
#[serde(tag = "op")]
enum LegacyDiskRecord {
    #[serde(rename = "v")]
    Vote { vote: VoteOf<TypeConfig> },
    #[serde(rename = "a")]
    Append { entry: EntryOf<TypeConfig> },
    #[serde(rename = "t")]
    Truncate { last: Option<LogIdOf<TypeConfig>> },
    #[serde(rename = "p")]
    Purge { id: LogIdOf<TypeConfig> },
}

impl From<LegacyDiskRecord> for DiskRecord {
    fn from(record: LegacyDiskRecord) -> Self {
        match record {
            LegacyDiskRecord::Vote { vote } => DiskRecord::Vote { vote },
            LegacyDiskRecord::Append { entry } => DiskRecord::Append { entry },
            LegacyDiskRecord::Truncate { last } => DiskRecord::Truncate { last },
            LegacyDiskRecord::Purge { id } => DiskRecord::Purge { id },
        }
    }
}

fn legacy_record(line: &str) -> Option<DiskRecord> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    if let Ok(record) = serde_json::from_value::<LegacyDiskRecord>(value.clone()) {
        return Some(record.into());
    }
    let entry = value.get("entry")?;
    let log_id: LogIdOf<TypeConfig> = serde_json::from_value(entry.get("log_id")?.clone()).ok()?;
    let membership = entry.get("payload")?.get("Membership")?;
    let configs: Vec<BTreeSet<u64>> =
        serde_json::from_value(membership.get("configs")?.clone()).ok()?;
    let nodes: Vec<u64> = configs.iter().flatten().copied().collect();
    let membership = Membership::new_with_defaults(configs, nodes);
    let entry = EntryOf::<TypeConfig>::new(log_id, EntryPayload::Membership(membership));
    Some(DiskRecord::Append { entry })
}

/// Read-only summary of a raft log, for diagnosing replay gaps.
pub fn inspect_log(path: impl AsRef<Path>) -> io::Result<Vec<String>> {
    let bytes = std::fs::read(path)?;
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 4 <= bytes.len() {
        let len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > bytes.len() {
            out.push(format!("TRUNCATED at {pos} len={len}"));
            break;
        }
        match bincode::deserialize::<DiskRecord>(&bytes[pos..pos + len]) {
            Ok(DiskRecord::Append { entry }) => out.push(format!(
                "Append index={} term={}",
                entry.log_id.index(),
                entry.log_id.leader_id.term
            )),
            Ok(DiskRecord::Purge { id }) => out.push(format!(
                "Purge index={} term={}",
                id.index(),
                id.leader_id.term
            )),
            Ok(DiskRecord::Truncate { last }) => {
                out.push(format!("Truncate last={:?}", last.map(|id| id.index())))
            }
            Ok(DiskRecord::Vote { vote }) => out.push(format!("Vote {:?}", vote)),
            Err(err) => out.push(format!("BAD at {pos}: {err}")),
        }
        pos += len;
    }
    Ok(out)
}

fn apply_record(state: &mut DiskState, record: DiskRecord) {
    match record {
        DiskRecord::Vote { vote } => state.vote = Some(vote),
        DiskRecord::Append { entry } => {
            state.entries.retain(|e| e.index() != entry.index());
            state.entries.push(entry);
            state.entries.sort_by_key(|e| e.index());
        }
        DiskRecord::Truncate { last } => {
            let keep = last.map(|id| id.index()).unwrap_or(0);
            state.entries.retain(|e| e.index() <= keep);
        }
        DiskRecord::Purge { id } => {
            state.purged = Some(id);
            state.entries.retain(|e| e.index() > id.index());
        }
    }
}

#[derive(Clone)]
pub struct DiskLogStore {
    inner: Arc<MemLogStore>,
    state: Arc<Mutex<DiskState>>,
    path: Arc<PathBuf>,
    write_lock: Arc<Mutex<()>>,
    // Group commit: writers take a sequence number after their bytes are in the
    // page cache; one of them fsyncs for the whole batch and the rest observe
    // that their sequence is already covered instead of issuing their own
    // fsync. Without this every Raft entry paid a full fsync before the
    // AppendEntries response was sent.
    fsync_lock: Arc<Mutex<()>>,
    written_seq: Arc<std::sync::atomic::AtomicU64>,
    synced_seq: Arc<std::sync::atomic::AtomicU64>,
    /// When non-zero, appends return after the page-cache write and a background
    /// thread fsyncs every interval (bounded crash-loss window, like RocketMQ's
    /// async flush). Zero keeps the default per-commit group commit.
    fsync_interval_ms: u64,
    _lock: Arc<std::fs::File>,
}

impl DiskLogStore {
    pub async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let lock_path = path.with_file_name(format!(
            "{}.lock",
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("raft.log")
        ));
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        fs2::FileExt::try_lock_exclusive(&lock_file).map_err(|err| {
            std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!("raft log is already open: {} ({err})", lock_path.display()),
            )
        })?;
        let mut state = DiskState::default();
        if let Ok(bytes) = std::fs::read(&path) {
            if bytes.first() == Some(&b'{') {
                if let Ok(text) = std::str::from_utf8(&bytes) {
                    for line in text.lines().filter(|line| !line.trim().is_empty()) {
                        if let Some(record) = legacy_record(line) {
                            apply_record(&mut state, record);
                        } else {
                            eprintln!("disk skip legacy record");
                        }
                    }
                }
            } else {
                let mut pos = 0usize;
                let mut corrupt_at = None;
                while pos + 4 <= bytes.len() {
                    let record_start = pos;
                    let len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
                    pos += 4;
                    if pos + len > bytes.len() {
                        corrupt_at = Some(record_start);
                        break;
                    }
                    if let Ok(record) = bincode::deserialize::<DiskRecord>(&bytes[pos..pos + len]) {
                        apply_record(&mut state, record);
                    } else {
                        eprintln!("disk truncate corrupt record at {record_start}");
                        corrupt_at = Some(record_start);
                        break;
                    }
                    pos += len;
                }
                if let Some(offset) = corrupt_at {
                    if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
                        let _ = file.set_len(offset as u64);
                        let _ = file.sync_all();
                    }
                }
            }
        }
        let inner = Arc::new(MemLogStore::new(Default::default()));
        if let Some(vote) = &state.vote {
            RaftLogStorage::save_vote(&mut Arc::clone(&inner), vote).await?;
        }
        if !state.entries.is_empty() {
            for entry in state.entries.clone() {
                RaftLogStorage::append(&mut Arc::clone(&inner), vec![entry], IOFlushed::noop())
                    .await?;
            }
        }
        if let Some(purged) = state.purged {
            RaftLogStorage::purge(&mut Arc::clone(&inner), purged).await?;
        }
        Ok(Self {
            inner,
            state: Arc::new(Mutex::new(state)),
            path: Arc::new(path),
            write_lock: Arc::new(Mutex::new(())),
            fsync_lock: Arc::new(Mutex::new(())),
            written_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            synced_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            fsync_interval_ms: std::env::var("MQ_RAFT_FSYNC_INTERVAL_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0),
            _lock: Arc::new(lock_file),
        })
    }

    fn ensure_flush_thread(&self) {
        static STARTED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
        if STARTED.set(()).is_err() {
            return;
        }
        let path = Arc::clone(&self.path);
        let lock = Arc::clone(&self.fsync_lock);
        let written = Arc::clone(&self.written_seq);
        let synced = Arc::clone(&self.synced_seq);
        let interval = std::time::Duration::from_millis(self.fsync_interval_ms);
        std::thread::spawn(move || loop {
            std::thread::sleep(interval);
            let guard = lock.lock().unwrap();
            let covered = written.load(std::sync::atomic::Ordering::SeqCst);
            if synced.load(std::sync::atomic::Ordering::SeqCst) >= covered {
                continue;
            }
            if let Ok(file) = std::fs::OpenOptions::new().append(true).open(&*path) {
                let _ = file.sync_data();
                FSYNC_COUNT.fetch_add(1, Ordering::Relaxed);
            }
            synced.store(covered, std::sync::atomic::Ordering::SeqCst);
            drop(guard);
        });
    }

    fn write_record(&self, record: DiskRecord) {
        self.write_records(vec![record]);
    }

    fn write_records(&self, records: Vec<DiskRecord>) {
        if records.is_empty() {
            return;
        }
        let mut buf = Vec::new();
        for record in records {
            let Ok(bytes) = bincode::serialize(&record) else {
                continue;
            };
            buf.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buf.extend_from_slice(&bytes);
        }
        if buf.is_empty() {
            return;
        }
        let seq = {
            let _guard = self.write_lock.lock().unwrap();
            let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&*self.path)
            else {
                return;
            };
            let _ = file.write_all(&buf);
            let _ = file.flush();
            self.written_seq
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1
        };
        // A committed Raft log entry must survive a host power loss, not just a
        // process crash: flush() only pushes to the page cache. One fsync covers
        // every write that reached the page cache before it started, so writers
        // that arrive while another thread is syncing skip their own fsync.
        if !fsync_enabled() {
            return;
        }
        if self.fsync_interval_ms > 0 {
            // Async flush mode: a background thread owns durability. Spawn it on
            // the first append so stores that never write pay nothing.
            self.ensure_flush_thread();
            return;
        }
        let _sync_guard = self.fsync_lock.lock().unwrap();
        if self.synced_seq.load(std::sync::atomic::Ordering::SeqCst) >= seq {
            return;
        }
        let covered = self.written_seq.load(std::sync::atomic::Ordering::SeqCst);
        if let Ok(file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&*self.path)
        {
            let _ = file.sync_data();
            FSYNC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        self.synced_seq
            .store(covered, std::sync::atomic::Ordering::SeqCst);
    }

    /// Rewrite the JSONL file from the in-memory state (compaction).
    fn rewrite(&self) {
        let state = self.state.lock().unwrap();
        let tmp = self.path.with_extension("compact");
        let Ok(mut file) = std::fs::File::create(&tmp) else {
            return;
        };
        let mut write = |record: &DiskRecord| {
            if let Ok(bytes) = bincode::serialize(record) {
                let len = (bytes.len() as u32).to_be_bytes();
                let _ = file.write_all(&len);
                let _ = file.write_all(&bytes);
            }
        };
        if let Some(vote) = state.vote {
            write(&DiskRecord::Vote { vote });
        }
        for entry in &state.entries {
            write(&DiskRecord::Append {
                entry: entry.clone(),
            });
        }
        if let Some(id) = state.purged {
            write(&DiskRecord::Purge { id });
        }
        let _ = file.flush();
        if fsync_enabled() {
            let _ = file.sync_all();
            FSYNC_COUNT.fetch_add(1, Ordering::Relaxed);
        }
        drop(file);
        let _ = std::fs::rename(&tmp, &*self.path);
        sync_parent_dir(&self.path);
    }
}

impl RaftLogReader<TypeConfig> for DiskLogStore {
    async fn try_get_log_entries<RB>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        RaftLogReader::try_get_log_entries(&mut Arc::clone(&self.inner), range).await
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        Ok(self.state.lock().unwrap().vote)
    }
}

impl RaftLogStorage<TypeConfig> for DiskLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        RaftLogStorage::get_log_state(&mut Arc::clone(&self.inner)).await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        self.state.lock().unwrap().vote = Some(*vote);
        self.write_record(DiskRecord::Vote { vote: *vote });
        RaftLogStorage::save_vote(&mut Arc::clone(&self.inner), vote).await
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        RaftLogStorage::save_committed(&mut Arc::clone(&self.inner), committed).await
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        RaftLogStorage::read_committed(&mut Arc::clone(&self.inner)).await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        {
            let mut state = self.state.lock().unwrap();
            let mut needs_sort = false;
            for entry in &entries {
                let in_order = state
                    .entries
                    .last()
                    .map(|last| last.index() < entry.index())
                    .unwrap_or(true);
                if !in_order {
                    state.entries.retain(|e| e.index() != entry.index());
                    needs_sort = true;
                }
                state.entries.push(entry.clone());
            }
            if needs_sort {
                state.entries.sort_by_key(|e| e.index());
            }
        }
        self.write_records(
            entries
                .iter()
                .map(|entry| DiskRecord::Append {
                    entry: entry.clone(),
                })
                .collect(),
        );
        RaftLogStorage::append(&mut Arc::clone(&self.inner), entries, callback).await
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        {
            let mut state = self.state.lock().unwrap();
            let keep = last_log_id.map(|id| id.index()).unwrap_or(0);
            state.entries.retain(|e| e.index() <= keep);
        }
        self.rewrite();
        RaftLogStorage::truncate_after(&mut Arc::clone(&self.inner), last_log_id).await
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        {
            let mut state = self.state.lock().unwrap();
            state.purged = Some(log_id);
            state.entries.retain(|e| e.index() > log_id.index());
        }
        self.rewrite();
        RaftLogStorage::purge(&mut Arc::clone(&self.inner), log_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::type_config::alias::LeaderIdOf;
    use openraft::vote::RaftLeaderId;

    #[tokio::test]
    async fn corrupt_tail_is_truncated_on_open() {
        let path = std::env::temp_dir().join(format!(
            "mq-rust-disk-corrupt-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let record = bincode::serialize(&DiskRecord::Truncate { last: None }).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(record.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&record);
        bytes.extend_from_slice(&[0, 0, 0, 255, 1, 2, 3]);
        std::fs::write(&path, &bytes).unwrap();
        let store = DiskLogStore::open(&path).await.unwrap();
        drop(store);
        let truncated = std::fs::metadata(&path).unwrap().len() as usize;
        assert_eq!(truncated, 4 + record.len());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("log.lock"));
    }

    #[tokio::test]
    async fn second_open_of_same_log_is_rejected() {
        let path = std::env::temp_dir().join(format!(
            "mq-rust-disk-lock-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        let first = DiskLogStore::open(&path).await.unwrap();
        assert!(
            DiskLogStore::open(&path).await.is_err(),
            "second open must fail while the first holds the lock"
        );
        drop(first);
        assert!(
            DiskLogStore::open(&path).await.is_ok(),
            "lock must be released after drop"
        );
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("log.lock"));
    }

    #[tokio::test]
    async fn append_fsyncs_the_log_file() {
        let path = std::env::temp_dir().join(format!(
            "mq-rust-disk-fsync-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        let before = fsync_count();
        let mut store = DiskLogStore::open(&path).await.unwrap();
        let log_id = LogIdOf::<TypeConfig>::new(LeaderIdOf::<TypeConfig>::new(1, 1), 1);
        let entry = EntryOf::<TypeConfig>::new_blank(log_id);
        RaftLogStorage::append(&mut store, vec![entry], IOFlushed::noop())
            .await
            .unwrap();
        assert!(
            fsync_count() > before,
            "append must fsync the raft log, not just flush"
        );
        drop(store);
        let mut reopened = DiskLogStore::open(&path).await.unwrap();
        let entries = RaftLogReader::try_get_log_entries(&mut reopened, 0..10)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("log.lock"));
    }

    #[test]
    fn legacy_membership_record_parses() {
        let line = r#"{"op":"a","entry":{"log_id":{"leader_id":{"term":0,"node_id":4},"index":0},"payload":{"Membership":{"configs":[[1,2,3,4]],"nodes":{"1":null,"2":null,"3":null,"4":null}}}}}"#;
        let record = legacy_record(line).expect("legacy membership record");
        match record {
            DiskRecord::Append { entry } => assert_eq!(entry.index(), 0),
            _ => panic!("expected append"),
        }
    }

    #[tokio::test]
    async fn conflicting_tail_is_truncated_and_replaced() {
        let path = std::env::temp_dir().join(format!(
            "mq-rust-disk-fork-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        let mut store = DiskLogStore::open(&path).await.unwrap();
        let leader = LeaderIdOf::<TypeConfig>::new(1, 1);
        for index in 1..=3 {
            let entry = EntryOf::<TypeConfig>::new_blank(LogIdOf::<TypeConfig>::new(leader, index));
            RaftLogStorage::append(&mut store, vec![entry], IOFlushed::noop())
                .await
                .unwrap();
        }

        // A follower with a conflicting suffix truncates before appending the
        // new leader's entries (openraft -> truncate_after).
        let keep = LogIdOf::<TypeConfig>::new(leader, 2);
        RaftLogStorage::truncate_after(&mut store, Some(keep))
            .await
            .unwrap();
        let entries = RaftLogReader::try_get_log_entries(&mut store, 0..10)
            .await
            .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.index())
                .collect::<Vec<_>>(),
            vec![1, 2]
        );

        let new_leader = LeaderIdOf::<TypeConfig>::new(2, 1);
        let replacement =
            EntryOf::<TypeConfig>::new_blank(LogIdOf::<TypeConfig>::new(new_leader, 2));
        RaftLogStorage::append(&mut store, vec![replacement], IOFlushed::noop())
            .await
            .unwrap();
        drop(store);

        // The truncation and the replacement must survive a restart.
        let mut reopened = DiskLogStore::open(&path).await.unwrap();
        let entries = RaftLogReader::try_get_log_entries(&mut reopened, 0..10)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].index(), 2);
        assert_eq!(entries[1].log_id.leader_id.term(), 2);
        assert_eq!(entries[0].log_id.leader_id.term(), 1);

        drop(reopened);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("log.lock"));
    }
}
