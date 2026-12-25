//! Storage primitives: CommitLog, ConsumeQueue and message indexes.
//! 存储原语：CommitLog、ConsumeQueue 与消息索引。
//!
//! CommitLog segments are append-only and CRC checked; ConsumeQueue entries are
//! fixed-size and persisted; the index log backs msgId/key lookups (4.9.8
//! `index/` files are read with a scan fallback). Mmap and sharded writers keep
//! the write path off the blocking thread pool.
//! CommitLog 段只追加并带 CRC；ConsumeQueue 定长持久化；索引日志支撑 msgId/key
//! 查询（4.9.8 `index/` 走扫描回退）。mmap 与分片写入避免占用阻塞线程池。

use crc32c::crc32c;
use memmap2::Mmap;
use mq_common::{MqError, Result};

pub mod index;
pub use index::{IndexFile, IndexHit};
#[cfg(feature = "rocksdb")]
pub mod rocks_cq;

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const RECORD_MAGIC: u32 = 0x4D51_5231; // "MQR1"
pub const RECORD_HEADER_LEN: usize = 12; // magic + len + crc32c
const MAX_RECORD_LEN: usize = 64 * 1024 * 1024;
/// RocketMQ `BLANK_MAGIC_CODE`: marks the start of the unwritten tail of a
/// preallocated CommitLog file.
const BLANK_MAGIC: u32 = 0xBBCC_DDEE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendResult {
    pub physical_offset: u64,
    pub wrote: usize,
    pub payload_len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub valid_bytes: u64,
    pub records: u64,
    pub truncated: bool,
}

/// On-disk record framing.
///
/// * `MqRust` — the historical layout: `MQR1` magic + payload length + CRC32C,
///   then the payload. Self-describing but **not** RocketMQ byte compatible.
/// * `RocketMq` — records are written back-to-back exactly as RocketMQ's
///   CommitLog does: the payload starts with its own 4-byte `TOTALSIZE`, and a
///   reader finds the next record at `offset + TOTALSIZE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordFormat {
    MqRust,
    RocketMq,
}

/// Append-only log with CRC-protected, length-prefixed records.
/// Records are rotated across segment files (`<base>`, `<base>.1`, ...).
/// Append-only CommitLog over preallocated, CRC-checked segment files.
/// 基于预分配、CRC 校验段文件的只追加 CommitLog。
pub struct CommitLog {
    path: PathBuf,
    segments: Vec<CommitSegment>,
    len: u64,
    base: u64,
    segment_bytes: u64,
    modern_names: bool,
    format: RecordFormat,
}

struct CommitSegment {
    base: u64,
    file: File,
    len: u64,
    map: Option<Mmap>,
}

const DEFAULT_COMMITLOG_SEGMENT_BYTES: u64 = 1024 * 1024 * 1024;

fn framed_len(format: RecordFormat, payload_len: usize) -> usize {
    match format {
        RecordFormat::MqRust => RECORD_HEADER_LEN + payload_len,
        RecordFormat::RocketMq => payload_len,
    }
}

fn frame_record(format: RecordFormat, payload: &[u8]) -> Result<Vec<u8>> {
    match format {
        RecordFormat::MqRust => {
            let mut buf = Vec::with_capacity(RECORD_HEADER_LEN + payload.len());
            buf.extend_from_slice(&RECORD_MAGIC.to_be_bytes());
            buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            buf.extend_from_slice(&crc32c(payload).to_be_bytes());
            buf.extend_from_slice(payload);
            Ok(buf)
        }
        RecordFormat::RocketMq => {
            if payload.len() < 4 {
                return Err(MqError::Store(
                    "rocketmq record needs a 4-byte TOTALSIZE".into(),
                ));
            }
            let declared = i32::from_be_bytes(payload[0..4].try_into().unwrap());
            if declared <= 0 || declared as usize != payload.len() {
                return Err(MqError::Store(format!(
                    "rocketmq TOTALSIZE {declared} does not match payload length {}",
                    payload.len()
                )));
            }
            Ok(payload.to_vec())
        }
    }
}

/// Decode every message in a commitlog segment file (MqRust framed or RocketMQ
/// records). Used by cold-read/backup verification of tiered segments.
/// 解码 commitlog 段文件中的全部消息（MqRust 帧或 RocketMQ 记录），用于分层段的
/// 冷读/备份校验。
pub fn decode_segment(bytes: &[u8]) -> Result<Vec<mq_protocol::message::StoredMessage>> {
    use mq_common::MqError;
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset + 4 <= bytes.len() {
        let magic = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if magic == BLANK_MAGIC || magic == 0 {
            break;
        }
        if magic == RECORD_MAGIC {
            if offset + RECORD_HEADER_LEN > bytes.len() {
                break;
            }
            let len =
                u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
            let crc = u32::from_be_bytes(bytes[offset + 8..offset + 12].try_into().unwrap());
            let start = offset + RECORD_HEADER_LEN;
            let end = start
                .checked_add(len)
                .ok_or_else(|| MqError::Store("commitlog record overflow".into()))?;
            if end > bytes.len() {
                break;
            }
            let payload = &bytes[start..end];
            if crc32c(payload) != crc {
                return Err(MqError::Store(format!(
                    "commitlog crc mismatch at {offset}"
                )));
            }
            let (message, used) = mq_protocol::message::StoredMessage::decode(payload)?;
            if used != payload.len() {
                return Err(MqError::Store(format!(
                    "commitlog record has trailing bytes at {offset}"
                )));
            }
            out.push(message);
            offset = end;
        } else {
            let (message, used) = mq_protocol::message::StoredMessage::decode(&bytes[offset..])?;
            if used == 0 {
                break;
            }
            out.push(message);
            offset += used;
        }
    }
    Ok(out)
}

impl CommitLog {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut log = Self::open_unrecovered(path)?;
        log.recover()?;
        Ok(log)
    }

    pub fn open_with_segment(path: impl AsRef<Path>, segment_bytes: u64) -> Result<Self> {
        let mut log = Self::open_unrecovered_with_segment(path, segment_bytes)?;
        log.recover()?;
        Ok(log)
    }

    /// Open a directory layout: first segment is `<dir>/00000000000000000000`,
    /// rotated segments use their 20-digit base offset.
    pub fn open_dir(dir: impl AsRef<Path>, segment_bytes: u64) -> Result<Self> {
        Self::open_dir_with_format(dir, segment_bytes, RecordFormat::MqRust)
    }

    /// Open a directory layout with an explicit record framing.
    pub fn open_dir_with_format(
        dir: impl AsRef<Path>,
        segment_bytes: u64,
        format: RecordFormat,
    ) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        if !dir.is_dir() {
            if dir.is_file() {
                Self::migrate_legacy_layout(&dir)?;
            } else {
                std::fs::create_dir_all(&dir)?;
            }
        }
        let path = dir.join("00000000000000000000");
        let mut log = Self::open_layout(path, segment_bytes, true, format)?;
        log.recover()?;
        Ok(log)
    }

    /// Open a directory layout without scanning/recovering records. Used by the
    /// lazy startup mode, which trusts the persisted data and the CQ index.
    pub fn open_dir_unrecovered_with_format(
        dir: impl AsRef<Path>,
        segment_bytes: u64,
        format: RecordFormat,
    ) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        if !dir.is_dir() {
            if dir.is_file() {
                Self::migrate_legacy_layout(&dir)?;
            } else {
                std::fs::create_dir_all(&dir)?;
            }
        }
        let path = dir.join("00000000000000000000");
        Self::open_layout(path, segment_bytes, true, format)
    }

    /// Migrate `<base>` / `<base>.N` into `<base>/000...` + 20-digit segments.
    fn migrate_legacy_layout(dir: &Path) -> Result<()> {
        let first = dir.join("00000000000000000000");
        let meta = PathBuf::from(format!("{}.meta", dir.display()));
        let temp = PathBuf::from(format!("{}.migrate", dir.display()));
        std::fs::rename(dir, &temp)?;
        std::fs::create_dir_all(dir)?;
        std::fs::rename(&temp, &first)?;
        let mut len = std::fs::metadata(&first)?.len();
        for index in 1..100_000usize {
            let old = PathBuf::from(format!("{}.{}", dir.display(), index));
            if !old.exists() {
                break;
            }
            let target = dir.join(format!("{:020}", len));
            len += std::fs::metadata(&old)?.len();
            std::fs::rename(old, target)?;
        }
        if meta.exists() {
            let target = PathBuf::from(format!("{}.meta", first.display()));
            std::fs::rename(meta, target)?;
        }
        Ok(())
    }

    /// Open without scanning; useful for tests and for a caller that wants the
    /// `RecoveryReport` from `recover()` itself.
    pub fn open_unrecovered(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_unrecovered_with_segment(path, DEFAULT_COMMITLOG_SEGMENT_BYTES)
    }

    pub fn open_unrecovered_with_segment(
        path: impl AsRef<Path>,
        segment_bytes: u64,
    ) -> Result<Self> {
        Self::open_layout(
            path.as_ref().to_path_buf(),
            segment_bytes,
            false,
            RecordFormat::MqRust,
        )
    }

    pub fn open_unrecovered_with_segment_format(
        path: impl AsRef<Path>,
        segment_bytes: u64,
        format: RecordFormat,
    ) -> Result<Self> {
        Self::open_layout(path.as_ref().to_path_buf(), segment_bytes, false, format)
    }

    fn open_layout(
        path: PathBuf,
        segment_bytes: u64,
        modern_names: bool,
        format: RecordFormat,
    ) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let segment_bytes = segment_bytes.max(1);
        let meta_path = PathBuf::from(format!("{}.meta", path.display()));
        let base = std::fs::read_to_string(&meta_path)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let mut segments = Vec::new();
        let mut len = base;
        if format == RecordFormat::RocketMq && modern_names {
            // RocketMQ names segments by their base offset; discover them by
            // listing the directory so preallocated files (full size on disk)
            // do not confuse the offset bookkeeping.
            let parent = path.parent().unwrap_or_else(|| Path::new("."));
            let mut files: Vec<(u64, PathBuf)> = Vec::new();
            if let Ok(entries) = std::fs::read_dir(parent) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.len() == 20 && name.bytes().all(|byte| byte.is_ascii_digit()) {
                        if let Ok(value) = name.parse::<u64>() {
                            files.push((value, entry.path()));
                        }
                    }
                }
            }
            if files.is_empty() {
                files.push((0, path.clone()));
            }
            files.sort_by_key(|(value, _)| *value);
            let first_name = files[0].0;
            for (name_value, segment_path) in files {
                let mut file = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&segment_path)?;
                if file.metadata()?.len() == 0 {
                    file.set_len(segment_bytes)?;
                    Self::write_blank(&mut file, 0)?;
                }
                // Preallocated segments report their full size; record-level
                // bounds are re-checked when a record is actually read.
                let file_len = file.metadata()?.len();
                segments.push(CommitSegment {
                    base: base + (name_value - first_name),
                    file,
                    len: file_len,
                    map: None,
                });
            }
            return Ok(Self {
                path,
                segments,
                len,
                base,
                segment_bytes,
                modern_names,
                format,
            });
        }
        for index in 0..100_000usize {
            let segment_path = if index == 0 {
                path.clone()
            } else if modern_names {
                path.parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(format!("{:020}", len))
            } else {
                PathBuf::from(format!("{}.{}", path.display(), index))
            };
            if index > 0 && !segment_path.exists() {
                break;
            }
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&segment_path)?;
            let file_len = file.metadata()?.len();
            if index > 0 && modern_names && file_len == 0 {
                break;
            }
            let map = if file_len > 0 {
                Some(unsafe { Mmap::map(&file)? })
            } else {
                None
            };
            segments.push(CommitSegment {
                base: len,
                file,
                len: file_len,
                map,
            });
            len += file_len;
        }
        Ok(Self {
            path,
            segments,
            len,
            base,
            segment_bytes,
            modern_names,
            format,
        })
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Bytes physically present across all segments.
    pub fn disk_bytes(&self) -> u64 {
        self.segments.iter().map(|segment| segment.len).sum()
    }

    fn segment_path(&self, index: usize) -> PathBuf {
        if !self.modern_names {
            return if index == 0 {
                self.path.clone()
            } else {
                PathBuf::from(format!("{}.{}", self.path.display(), index))
            };
        }
        if index == 0 {
            self.path.clone()
        } else {
            let base = self
                .segments
                .get(index)
                .map(|segment| segment.base)
                .unwrap_or(self.len);
            self.path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(format!("{:020}", base))
        }
    }

    fn write_at(file: &mut File, relative: u64, buf: &[u8]) -> Result<()> {
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut written = 0;
            while written < buf.len() {
                let n = file.seek_write(&buf[written..], relative + written as u64)?;
                if n == 0 {
                    return Err(MqError::Store("short commitlog write".into()));
                }
                written += n;
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            // pwrite avoids a separate lseek syscall and the shared file cursor
            // on every commitlog append (Windows already uses seek_write).
            file.write_all_at(buf, relative)?;
        }
        #[cfg(not(any(unix, windows)))]
        {
            file.seek(SeekFrom::Start(relative))?;
            file.write_all(buf)?;
        }
        Ok(())
    }

    /// Write the RocketMQ blank marker at `offset` (start of the unwritten tail).
    fn write_blank(file: &mut File, offset: u64) -> Result<()> {
        Self::write_at(file, offset, &BLANK_MAGIC.to_be_bytes())
    }

    /// Append and return the offset where the record starts.
    pub fn append(&mut self, payload: &[u8]) -> Result<AppendResult> {
        if payload.is_empty() {
            return Err(MqError::Store("empty commitlog payload".into()));
        }
        if payload.len() > MAX_RECORD_LEN {
            return Err(MqError::Store(format!(
                "commitlog payload too large: {}",
                payload.len()
            )));
        }
        let record_len = framed_len(self.format, payload.len());
        self.ensure_capacity(record_len)?;
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| MqError::Store("missing commitlog segment".into()))?;
        let offset = segment.base + segment.len;
        let buf = frame_record(self.format, payload)?;
        Self::write_at(&mut segment.file, segment.len, &buf)?;
        segment.len += record_len as u64;
        if self.format == RecordFormat::RocketMq && segment.len + 4 <= self.segment_bytes {
            // RocketMQ marks the start of the unwritten tail with BLANK_MAGIC.
            Self::write_blank(&mut segment.file, segment.len)?;
        }
        segment.map = None;
        self.len = offset + record_len as u64;
        Ok(AppendResult {
            physical_offset: offset,
            wrote: record_len,
            payload_len: payload.len(),
        })
    }

    /// Append a payload using a reusable scratch buffer, avoiding one
    /// allocation per record in the commit writer hot path.
    pub fn append_buffered(
        &mut self,
        payload: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Result<AppendResult> {
        if payload.is_empty() {
            return Err(MqError::Store("empty commitlog payload".into()));
        }
        if payload.len() > MAX_RECORD_LEN {
            return Err(MqError::Store(format!(
                "commitlog payload too large: {}",
                payload.len()
            )));
        }
        let record_len = framed_len(self.format, payload.len());
        self.ensure_capacity(record_len)?;
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| MqError::Store("missing commitlog segment".into()))?;
        let offset = segment.base + segment.len;
        let bytes: &[u8] = match self.format {
            RecordFormat::MqRust => {
                scratch.clear();
                scratch.reserve(RECORD_HEADER_LEN + payload.len());
                scratch.extend_from_slice(&RECORD_MAGIC.to_be_bytes());
                scratch.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                scratch.extend_from_slice(&crc32c(payload).to_be_bytes());
                scratch.extend_from_slice(payload);
                scratch.as_slice()
            }
            RecordFormat::RocketMq => {
                if payload.len() < 4 {
                    return Err(MqError::Store(
                        "rocketmq record needs a 4-byte TOTALSIZE".into(),
                    ));
                }
                let declared = i32::from_be_bytes(payload[0..4].try_into().unwrap());
                if declared <= 0 || declared as usize != payload.len() {
                    return Err(MqError::Store(format!(
                        "rocketmq TOTALSIZE {declared} does not match payload length {}",
                        payload.len()
                    )));
                }
                payload
            }
        };
        Self::write_at(&mut segment.file, segment.len, bytes)?;
        segment.len += record_len as u64;
        if self.format == RecordFormat::RocketMq && segment.len + 4 <= self.segment_bytes {
            Self::write_blank(&mut segment.file, segment.len)?;
        }
        segment.map = None;
        self.len = offset + record_len as u64;
        Ok(AppendResult {
            physical_offset: offset,
            wrote: record_len,
            payload_len: payload.len(),
        })
    }

    /// Append two MqRust records with one write syscall. Record headers, CRC,
    /// offsets, segment rotation and returned offsets are identical to two
    /// consecutive `append_buffered` calls; the caller registers both messages
    /// after the durable layout has been extended.
    pub fn append_pair(
        &mut self,
        first: &[u8],
        second: &[u8],
    ) -> Result<(AppendResult, AppendResult)> {
        if self.format != RecordFormat::MqRust {
            return Ok((self.append(first)?, self.append(second)?));
        }
        if first.is_empty() || second.is_empty() {
            return Err(MqError::Store("empty commitlog payload".into()));
        }
        if first.len() > MAX_RECORD_LEN || second.len() > MAX_RECORD_LEN {
            return Err(MqError::Store("commitlog payload too large".into()));
        }
        let first_len = framed_len(self.format, first.len());
        let second_len = framed_len(self.format, second.len());
        let total = first_len + second_len;
        self.ensure_capacity(total)?;
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| MqError::Store("missing commitlog segment".into()))?;
        let offset = segment.base + segment.len;
        let mut buf = Vec::with_capacity(total);
        for payload in [first, second] {
            buf.extend_from_slice(&RECORD_MAGIC.to_be_bytes());
            buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            buf.extend_from_slice(&crc32c(payload).to_be_bytes());
            buf.extend_from_slice(payload);
        }
        Self::write_at(&mut segment.file, segment.len, &buf)?;
        segment.len += total as u64;
        segment.map = None;
        self.len = offset + total as u64;
        Ok((
            AppendResult {
                physical_offset: offset,
                wrote: first_len,
                payload_len: first.len(),
            },
            AppendResult {
                physical_offset: offset + first_len as u64,
                wrote: second_len,
                payload_len: second.len(),
            },
        ))
    }

    fn ensure_capacity(&mut self, record_len: usize) -> Result<()> {
        let need_new = match self.segments.last() {
            Some(segment) => {
                segment.len > 0 && segment.len + record_len as u64 > self.segment_bytes
            }
            None => true,
        };
        if need_new {
            if self.format == RecordFormat::RocketMq {
                // RocketMQ file names are segment-aligned bases; a record that
                // does not fit leaves the rest of the segment blank instead of
                // continuing at the mid-file offset.
                if let Some(segment) = self.segments.last() {
                    self.len = segment.base + self.segment_bytes;
                }
            }
            let index = self.segments.len();
            let path = self.segment_path(index);
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            if self.format == RecordFormat::RocketMq {
                // RocketMQ preallocates the whole file and marks the tail blank.
                file.set_len(self.segment_bytes)?;
                Self::write_blank(&mut file, 0)?;
            }
            self.segments.push(CommitSegment {
                base: self.len,
                file,
                len: 0,
                map: None,
            });
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        for segment in &mut self.segments {
            segment.file.sync_data()?;
        }
        Ok(())
    }

    /// Truncate the log to zero and remove rotated segment files.
    pub fn truncate(&mut self) -> Result<()> {
        self.segments.clear();
        if self.modern_names {
            if let Some(parent) = self.path.parent() {
                if let Ok(entries) = std::fs::read_dir(parent) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let name = name.to_string_lossy();
                        if name.len() == 20
                            && name.bytes().all(|byte| byte.is_ascii_digit())
                            && entry.path() != self.path
                        {
                            let _ = std::fs::remove_file(entry.path());
                        }
                    }
                }
            }
        } else {
            for index in 1..100_000usize {
                let path = self.segment_path(index);
                if !path.exists() {
                    break;
                }
                let _ = std::fs::remove_file(path);
            }
        }
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&self.path)?;
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        if self.format == RecordFormat::RocketMq {
            file.set_len(self.segment_bytes)?;
            Self::write_blank(&mut file, 0)?;
        }
        self.segments = vec![CommitSegment {
            base: 0,
            file,
            len: 0,
            map: None,
        }];
        self.len = 0;
        self.base = 0;
        self.persist_base();
        Ok(())
    }

    fn meta_path(&self) -> PathBuf {
        PathBuf::from(format!("{}.meta", self.path.display()))
    }

    fn persist_base(&self) {
        let _ = std::fs::write(self.meta_path(), self.base.to_string());
    }

    /// Delete whole segments ending at or before `cutoff`. The last segment is
    /// always kept; global offsets remain unchanged.
    pub fn trim_prefix(&mut self, cutoff: u64) -> Result<u64> {
        let mut drop_count = 0usize;
        while drop_count + 1 < self.segments.len()
            && self.segments[drop_count].base + self.segments[drop_count].len <= cutoff
        {
            drop_count += 1;
        }
        let old_base = self.base;
        let old_lens: Vec<u64> = self.segments.iter().map(|s| s.len).collect();
        let old_paths: Vec<PathBuf> = (0..self.segments.len())
            .map(|i| self.segment_path(i))
            .collect();
        if let Some(target) = (drop_count..self.segments.len()).find(|&index| {
            let segment = &self.segments[index];
            cutoff > segment.base && cutoff < segment.base + segment.len
        }) {
            let segment = &self.segments[target];
            let relative = (cutoff - segment.base) as usize;
            let mut file = File::open(&old_paths[target])?;
            file.seek(SeekFrom::Start(relative as u64))?;
            let mut tail = Vec::new();
            file.read_to_end(&mut tail)?;
            for path in &old_paths[..target] {
                let _ = std::fs::remove_file(path);
            }
            self.segments.clear();
            let temp = self.path.with_extension("trim");
            {
                let mut out = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&temp)?;
                out.write_all(&tail)?;
                out.sync_data()?;
            }
            std::fs::rename(&temp, &self.path)?;
            let mut new_base = cutoff + (old_lens[target] - relative as u64);
            for index in target + 1..old_paths.len() {
                let new_path = if self.modern_names {
                    self.path
                        .parent()
                        .unwrap_or_else(|| Path::new("."))
                        .join(format!("{:020}", new_base))
                } else {
                    PathBuf::from(format!("{}.{}", self.path.display(), index - target))
                };
                std::fs::rename(&old_paths[index], new_path)?;
                new_base += old_lens[index];
            }
            self.base = cutoff;
            self.persist_base();
            self.reopen_segments()?;
            return Ok(cutoff - old_base);
        }
        if drop_count == 0 {
            return Ok(0);
        }
        let freed: u64 = self.segments[..drop_count].iter().map(|s| s.len).sum();
        if self.modern_names {
            for path in &old_paths[..drop_count] {
                let _ = std::fs::remove_file(path);
            }
            self.segments.clear();
            let new_base = self.base + freed;
            let mut len = new_base;
            for (offset, old_path) in old_paths[drop_count..].iter().enumerate() {
                let target = if offset == 0 {
                    self.path.clone()
                } else {
                    self.path
                        .parent()
                        .unwrap_or_else(|| Path::new("."))
                        .join(format!("{:020}", len))
                };
                std::fs::rename(old_path, target)?;
                len += old_lens[drop_count + offset];
            }
            self.base = new_base;
            self.persist_base();
            self.reopen_segments()?;
            return Ok(freed);
        }
        let old_count = self.segments.len();
        self.segments.clear();
        for index in 0..drop_count {
            let path = if index == 0 {
                self.path.clone()
            } else {
                PathBuf::from(format!("{}.{}", self.path.display(), index))
            };
            let _ = std::fs::remove_file(path);
        }
        for index in drop_count..old_count {
            let from = if index == 0 {
                self.path.clone()
            } else {
                PathBuf::from(format!("{}.{}", self.path.display(), index))
            };
            let to_index = index - drop_count;
            let to = if to_index == 0 {
                self.path.clone()
            } else {
                PathBuf::from(format!("{}.{}", self.path.display(), to_index))
            };
            std::fs::rename(from, to)?;
        }
        self.base += freed;
        self.persist_base();
        self.reopen_segments()?;
        Ok(freed)
    }

    fn reopen_segments(&mut self) -> Result<()> {
        let mut segments = Vec::new();
        let mut len = self.base;
        for index in 0..100_000usize {
            let path = if index == 0 {
                self.path.clone()
            } else if self.modern_names {
                self.path
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(format!("{:020}", len))
            } else {
                PathBuf::from(format!("{}.{}", self.path.display(), index))
            };
            if index > 0 && !path.exists() {
                break;
            }
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            let file_len = file.metadata()?.len();
            let map = if file_len > 0 {
                Some(unsafe { Mmap::map(&file)? })
            } else {
                None
            };
            segments.push(CommitSegment {
                base: len,
                file,
                len: file_len,
                map,
            });
            len += file_len;
            if index > 0 && self.modern_names && file_len == 0 {
                break;
            }
        }
        self.segments = segments;
        Ok(())
    }

    /// Append several records. If the batch fits in the current segment it is
    /// written with one syscall; otherwise records are appended one by one.
    pub fn append_batch(&mut self, payloads: &[Vec<u8>]) -> Result<Vec<AppendResult>> {
        if payloads.is_empty() {
            return Ok(Vec::new());
        }
        let total: usize = payloads
            .iter()
            .map(|payload| framed_len(self.format, payload.len()))
            .sum();
        let fits = match self.segments.last() {
            Some(segment) => segment.len == 0 || segment.len + total as u64 <= self.segment_bytes,
            None => false,
        };
        if !fits {
            return payloads
                .iter()
                .map(|payload| self.append(payload))
                .collect();
        }
        let mut buf = Vec::with_capacity(total);
        let mut results = Vec::with_capacity(payloads.len());
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| MqError::Store("missing commitlog segment".into()))?;
        let mut offset = segment.base + segment.len;
        for payload in payloads {
            if payload.is_empty() {
                return Err(MqError::Store("empty commitlog payload".into()));
            }
            if payload.len() > MAX_RECORD_LEN {
                return Err(MqError::Store(format!(
                    "commitlog payload too large: {}",
                    payload.len()
                )));
            }
            let record_len = framed_len(self.format, payload.len());
            buf.extend_from_slice(&frame_record(self.format, payload)?);
            results.push(AppendResult {
                physical_offset: offset,
                wrote: record_len,
                payload_len: payload.len(),
            });
            offset += record_len as u64;
        }
        Self::write_at(&mut segment.file, segment.len, &buf)?;
        segment.len += total as u64;
        if self.format == RecordFormat::RocketMq && segment.len + 4 <= self.segment_bytes {
            Self::write_blank(&mut segment.file, segment.len)?;
        }
        segment.map = None;
        self.len = offset;
        Ok(results)
    }

    /// Read one record starting at `offset`.
    pub fn read_at(&mut self, offset: u64) -> Result<Vec<u8>> {
        self.read_at_mode(offset, !read_mode_is_file())
    }

    pub fn read_at_mode(&mut self, offset: u64, use_map: bool) -> Result<Vec<u8>> {
        if self.format == RecordFormat::RocketMq {
            return self.read_at_rocketmq(offset);
        }
        if offset + RECORD_HEADER_LEN as u64 > self.len {
            return Err(MqError::Store(format!("offset out of range: {offset}")));
        }
        let segment = self
            .segments
            .iter_mut()
            .find(|segment| offset >= segment.base && offset < segment.base + segment.len)
            .ok_or_else(|| MqError::Store(format!("offset not in any segment: {offset}")))?;
        let relative = offset - segment.base;
        let mut header = [0u8; RECORD_HEADER_LEN];
        let header_in_map = use_map
            && segment
                .map
                .as_ref()
                .map(|map| relative + RECORD_HEADER_LEN as u64 <= map.len() as u64)
                .unwrap_or(false);
        if header_in_map {
            let map = segment.map.as_ref().unwrap();
            header.copy_from_slice(&map[relative as usize..relative as usize + RECORD_HEADER_LEN]);
        } else {
            segment.file.seek(SeekFrom::Start(relative))?;
            segment.file.read_exact(&mut header)?;
        }
        let magic = u32::from_be_bytes(header[0..4].try_into().unwrap());
        if magic != RECORD_MAGIC {
            return Err(MqError::Store(format!("bad record magic at {offset}")));
        }
        let len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
        if len == 0 || len > MAX_RECORD_LEN {
            return Err(MqError::Store(format!(
                "bad record length at {offset}: {len}"
            )));
        }
        let expected_crc = u32::from_be_bytes(header[8..12].try_into().unwrap());
        let needed = relative + RECORD_HEADER_LEN as u64 + len as u64;
        let payload = if use_map {
            let needs_map = segment
                .map
                .as_ref()
                .map(|map| needed > map.len() as u64)
                .unwrap_or(true);
            if needs_map {
                segment.map = Some(unsafe { Mmap::map(&segment.file)? });
            }
            let map = segment.map.as_ref().unwrap();
            map[relative as usize + RECORD_HEADER_LEN..needed as usize].to_vec()
        } else {
            let mut payload = vec![0u8; len];
            segment
                .file
                .seek(SeekFrom::Start(relative + RECORD_HEADER_LEN as u64))?;
            segment.file.read_exact(&mut payload)?;
            payload
        };
        let actual_crc = crc32c(&payload);
        if actual_crc != expected_crc {
            return Err(MqError::Store(format!(
                "commitlog crc mismatch at {offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }
        Ok(payload)
    }

    fn read_at_rocketmq(&mut self, offset: u64) -> Result<Vec<u8>> {
        let segment = self
            .segments
            .iter_mut()
            .find(|segment| offset >= segment.base && offset < segment.base + segment.len)
            .ok_or_else(|| MqError::Store(format!("offset not in any segment: {offset}")))?;
        let relative = offset - segment.base;
        let mut head = [0u8; 4];
        segment.file.seek(SeekFrom::Start(relative))?;
        segment.file.read_exact(&mut head)?;
        let total = i32::from_be_bytes(head);
        if total < 4 || total as usize > MAX_RECORD_LEN {
            return Err(MqError::Store(format!(
                "bad rocketmq record size at {offset}: {total}"
            )));
        }
        let needed = relative + total as u64;
        let needs_map = segment
            .map
            .as_ref()
            .map(|map| needed > map.len() as u64)
            .unwrap_or(true);
        if needs_map {
            segment.map = Some(unsafe { Mmap::map(&segment.file)? });
        }
        let map = segment.map.as_ref().unwrap();
        Ok(map[relative as usize..needed as usize].to_vec())
    }

    fn scan_rocketmq(&mut self) -> Result<Vec<Vec<u8>>> {
        let mut out = Vec::new();
        for segment in &mut self.segments {
            let mut pos = 0u64;
            while pos + 4 <= segment.len {
                segment.file.seek(SeekFrom::Start(pos))?;
                let mut payload = vec![0u8; 4];
                if segment.file.read_exact(&mut payload).is_err() {
                    break;
                }
                let total = i32::from_be_bytes(payload[0..4].try_into().unwrap());
                if total == 0 || total as u32 == BLANK_MAGIC {
                    break;
                }
                if total < 4 || total as usize > MAX_RECORD_LEN || pos + total as u64 > segment.len
                {
                    break;
                }
                let total = total as usize;
                payload.resize(total, 0);
                if total > 4 && segment.file.read_exact(&mut payload[4..]).is_err() {
                    break;
                }
                out.push(payload);
                pos += total as u64;
            }
        }
        Ok(out)
    }

    fn recover_rocketmq(&mut self) -> Result<RecoveryReport> {
        let mut valid_bytes = 0u64;
        let mut records = 0u64;
        let mut truncated = false;
        let mut keep_segments = self.segments.len();
        for index in 0..self.segments.len() {
            let segment = &mut self.segments[index];
            let file_len = segment.file.metadata()?.len();
            let mut pos = 0u64;
            let mut corrupt = false;
            while pos + 4 <= file_len {
                segment.file.seek(SeekFrom::Start(pos))?;
                let mut head = [0u8; 4];
                if segment.file.read_exact(&mut head).is_err() {
                    corrupt = true;
                    break;
                }
                let total = i32::from_be_bytes(head);
                if total == 0 || total as u32 == BLANK_MAGIC {
                    // Normal end of a preallocated segment: the rest is blank.
                    break;
                }
                if total < 4 || total as usize > MAX_RECORD_LEN {
                    corrupt = true;
                    break;
                }
                let end = pos + total as u64;
                if end > self.segment_bytes || end > file_len {
                    corrupt = true;
                    break;
                }
                pos = end;
                records += 1;
            }
            if corrupt {
                segment.map = None;
                segment.file.set_len(pos)?;
                segment.file.sync_all()?;
                segment.len = pos;
                valid_bytes += pos;
                keep_segments = index + 1;
                truncated = true;
                break;
            }
            segment.len = pos;
            valid_bytes += pos;
        }
        if keep_segments < self.segments.len() {
            for index in keep_segments..self.segments.len() {
                let path = self.segment_path(index);
                let _ = std::fs::remove_file(path);
            }
            self.segments.truncate(keep_segments);
        }
        // Keep the name-derived bases: a partially written preallocated segment
        // does not shift the next segment's physical offset.
        self.len = match self.segments.last() {
            Some(segment) => segment.base + segment.len,
            None => self.base,
        };
        Ok(RecoveryReport {
            valid_bytes,
            records,
            truncated,
        })
    }

    /// Read every complete record, across all segments.
    pub fn scan(&mut self) -> Result<Vec<Vec<u8>>> {
        if self.format == RecordFormat::RocketMq {
            return self.scan_rocketmq();
        }
        let mut out = Vec::new();
        for segment in &mut self.segments {
            let mut pos = 0u64;
            while pos + RECORD_HEADER_LEN as u64 <= segment.len {
                segment.file.seek(SeekFrom::Start(pos))?;
                let mut header = [0u8; RECORD_HEADER_LEN];
                if segment.file.read_exact(&mut header).is_err() {
                    break;
                }
                let magic = u32::from_be_bytes(header[0..4].try_into().unwrap());
                let len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
                if magic != RECORD_MAGIC || len == 0 || len > MAX_RECORD_LEN {
                    break;
                }
                let mut payload = vec![0u8; len];
                if segment.file.read_exact(&mut payload).is_err() {
                    break;
                }
                out.push(payload);
                pos += RECORD_HEADER_LEN as u64 + len as u64;
            }
        }
        Ok(out)
    }

    /// Scan records sequentially, reusing one payload buffer instead of
    /// allocating a `Vec` per record. Used by startup replay, which only needs
    /// to decode each record once.
    pub fn scan_each<F>(&mut self, mut visit: F) -> Result<()>
    where
        F: FnMut(&[u8]),
    {
        if self.format == RecordFormat::RocketMq {
            for payload in self.scan_rocketmq()? {
                visit(&payload);
            }
            return Ok(());
        }
        let mut payload = Vec::new();
        for segment in &mut self.segments {
            segment.file.seek(SeekFrom::Start(0))?;
            let mut pos = 0u64;
            while pos + RECORD_HEADER_LEN as u64 <= segment.len {
                let mut header = [0u8; RECORD_HEADER_LEN];
                if segment.file.read_exact(&mut header).is_err() {
                    break;
                }
                let magic = u32::from_be_bytes(header[0..4].try_into().unwrap());
                let len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
                if magic != RECORD_MAGIC || len == 0 || len > MAX_RECORD_LEN {
                    break;
                }
                payload.resize(len, 0);
                if segment.file.read_exact(&mut payload).is_err() {
                    break;
                }
                visit(&payload);
                pos += RECORD_HEADER_LEN as u64 + len as u64;
            }
        }
        Ok(())
    }

    /// Scan records and truncate an incomplete / corrupt tail, including
    /// deleting later segments.
    pub fn recover(&mut self) -> Result<RecoveryReport> {
        if self.format == RecordFormat::RocketMq {
            return self.recover_rocketmq();
        }
        let mut valid_bytes = 0u64;
        let mut records = 0u64;
        let mut truncated = false;
        let mut keep_segments = self.segments.len();
        for index in 0..self.segments.len() {
            let segment = &mut self.segments[index];
            let file_len = segment.file.metadata()?.len();
            let mut pos = 0u64;
            let mut corrupt = false;
            while pos + RECORD_HEADER_LEN as u64 <= file_len {
                segment.file.seek(SeekFrom::Start(pos))?;
                let mut header = [0u8; RECORD_HEADER_LEN];
                if segment.file.read_exact(&mut header).is_err() {
                    corrupt = true;
                    break;
                }
                let magic = u32::from_be_bytes(header[0..4].try_into().unwrap());
                let len = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
                let expected_crc = u32::from_be_bytes(header[8..12].try_into().unwrap());
                if magic != RECORD_MAGIC || len == 0 || len > MAX_RECORD_LEN {
                    corrupt = true;
                    break;
                }
                let end = pos + RECORD_HEADER_LEN as u64 + len as u64;
                if end > file_len {
                    corrupt = true;
                    break;
                }
                let mut payload = vec![0u8; len];
                if segment.file.read_exact(&mut payload).is_err()
                    || crc32c(&payload) != expected_crc
                {
                    corrupt = true;
                    break;
                }
                pos = end;
                records += 1;
            }
            if corrupt || pos != file_len {
                segment.map = None;
                segment.file.set_len(pos)?;
                segment.file.sync_all()?;
                segment.len = pos;
                valid_bytes += pos;
                keep_segments = index + 1;
                truncated = true;
                break;
            }
            valid_bytes += pos;
        }
        if keep_segments < self.segments.len() {
            for index in keep_segments..self.segments.len() {
                let path = self.segment_path(index);
                let _ = std::fs::remove_file(path);
            }
            self.segments.truncate(keep_segments);
        }
        self.len = self.base + valid_bytes;
        let mut base = self.base;
        for segment in &mut self.segments {
            segment.base = base;
            base += segment.len;
        }
        Ok(RecoveryReport {
            valid_bytes,
            records,
            truncated,
        })
    }
}

const CQ_ENTRY_LEN: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CqEntry {
    pub commitlog_offset: i64,
    pub msg_size: i32,
    pub tag_hash: i64,
}

/// Cold-read byte-per-second limit (0 = unlimited) and last-read instant.
static COLD_READ_BPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static COLD_READ_LAST: std::sync::OnceLock<std::sync::Mutex<Option<std::time::Instant>>> =
    std::sync::OnceLock::new();

/// Set the tiered cold-read throttle. 设置分层冷读限速。
pub fn set_cold_read_bytes_per_second(bps: u64) {
    COLD_READ_BPS.store(bps, std::sync::atomic::Ordering::Relaxed);
}

/// Throttle a cold read of `bytes` to the configured rate.
/// 按配置速率对 `bytes` 冷读限速。
pub fn throttle_cold_read(bytes: u64) {
    let bps = COLD_READ_BPS.load(std::sync::atomic::Ordering::Relaxed);
    if bps == 0 || bytes == 0 {
        return;
    }
    let state = COLD_READ_LAST.get_or_init(|| std::sync::Mutex::new(None));
    let now = std::time::Instant::now();
    let mut last = state.lock().unwrap();
    if let Some(previous) = *last {
        let expected = std::time::Duration::from_secs_f64(bytes as f64 / bps as f64);
        let elapsed = now.saturating_duration_since(previous);
        if elapsed < expected {
            std::thread::sleep(expected - elapsed);
        }
    }
    *last = Some(std::time::Instant::now());
}

/// When true, commitlog reads bypass mmap and use file I/O.
static READ_MODE_FILE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Set the commitlog read mode.
pub fn set_read_mode_file(file: bool) {
    READ_MODE_FILE.store(file, std::sync::atomic::Ordering::Relaxed);
}

pub fn read_mode_is_file() -> bool {
    READ_MODE_FILE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Fixed 20-byte index entries pointing into the CommitLog.
/// Entries are rotated across segment files (`<base>`, `<base>.1`, ...).
pub struct ConsumeQueue {
    path: PathBuf,
    segments: Vec<File>,
    maps: Vec<Option<Mmap>>,
    entries: u64,
    /// Entries appended in memory but not yet pwrite'd to CQ segments.
    pending: Vec<CqEntry>,
    /// 0 disables buffering (lazy/read-only/repair paths).
    buffer_limit: usize,
    segment_entries: u64,
    /// RocketMQ names CQ segments by their start byte offset (`0, 6_000_000,
    /// ...` for 300k×20B). The historical mq-rust layout used the entry index.
    byte_offset_names: bool,
    /// Optional RocksDB mirror of CQ entries (feature `rocksdb`).
    #[cfg(feature = "rocksdb")]
    rocks: Option<crate::rocks_cq::RocksCq>,
}

const CQ_SEGMENT_ENTRIES: u64 = 300_000;

fn cq_segment_path(base: &Path, index: usize, segment_entries: u64, byte_offsets: bool) -> PathBuf {
    let dir = base.parent().unwrap_or_else(|| Path::new("."));
    if index == 0 {
        dir.join("00000000000000000000")
    } else if byte_offsets {
        dir.join(format!(
            "{:020}",
            index as u64 * segment_entries * CQ_ENTRY_LEN as u64
        ))
    } else {
        dir.join(format!("{:020}", index as u64 * segment_entries))
    }
}

fn cq_legacy_path(base: &Path, index: usize) -> PathBuf {
    if index == 0 {
        base.to_path_buf()
    } else {
        PathBuf::from(format!("{}.{}", base.display(), index))
    }
}

impl ConsumeQueue {
    fn segment_path(&self, index: usize) -> PathBuf {
        cq_segment_path(
            &self.path,
            index,
            self.segment_entries,
            self.byte_offset_names,
        )
    }

    /// Migrate `<topic>/<queueId>.cq` (+ `.1`, `.2`, ...) into the modern
    /// `<topic>/<queueId>/000...` layout when opening the modern path.
    fn migrate_legacy_cq(path: &Path) -> Result<()> {
        if path.exists() {
            return Ok(());
        }
        let Some(queue_dir) = path.parent() else {
            return Ok(());
        };
        let Some(topic_dir) = queue_dir.parent() else {
            return Ok(());
        };
        let Some(queue_name) = queue_dir.file_name() else {
            return Ok(());
        };
        let legacy = topic_dir.join(format!("{}.cq", queue_name.to_string_lossy()));
        if !legacy.is_file() {
            return Ok(());
        }
        std::fs::create_dir_all(queue_dir)?;
        std::fs::rename(&legacy, path)?;
        let mut entries = std::fs::metadata(path)?.len() / CQ_ENTRY_LEN as u64;
        for index in 1..100_000usize {
            let old = topic_dir.join(format!("{}.cq.{}", queue_name.to_string_lossy(), index));
            if !old.exists() {
                break;
            }
            let target = queue_dir.join(format!("{:020}", entries));
            entries += std::fs::metadata(&old)?.len() / CQ_ENTRY_LEN as u64;
            std::fs::rename(old, target)?;
        }
        Ok(())
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_segment(path, CQ_SEGMENT_ENTRIES)
    }

    pub fn open_with_segment(path: impl AsRef<Path>, segment_entries: u64) -> Result<Self> {
        Self::open_with_segment_naming(path, segment_entries, false)
    }

    /// Open a ConsumeQueue with explicit segment naming. `byte_offset_names`
    /// selects the RocketMQ layout (`<index * entries * 20>`); the historical
    /// entry-index names are still accepted and migrated on first touch.
    pub fn open_with_segment_naming(
        path: impl AsRef<Path>,
        segment_entries: u64,
        byte_offset_names: bool,
    ) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let segment_entries = segment_entries.max(1);
        Self::migrate_legacy_cq(&path)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut segments = Vec::new();
        let mut maps = Vec::new();
        let mut entries = 0u64;
        for index in 0..100_000usize {
            let modern = cq_segment_path(&path, index, segment_entries, byte_offset_names);
            let alternate = cq_segment_path(&path, index, segment_entries, !byte_offset_names);
            let legacy = cq_legacy_path(&path, index);
            let segment = if modern.exists() {
                modern
            } else if alternate.exists() {
                if byte_offset_names {
                    // One-time migration to RocketMQ byte-offset file names.
                    let _ = std::fs::rename(&alternate, &modern);
                }
                if byte_offset_names {
                    modern
                } else {
                    alternate
                }
            } else if legacy.exists() {
                legacy
            } else if index == 0 {
                modern
            } else {
                break;
            };
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&segment)?;
            entries += file.metadata()?.len() / CQ_ENTRY_LEN as u64;
            let file_len = file.metadata()?.len();
            maps.push(if file_len > 0 {
                Some(unsafe { Mmap::map(&file)? })
            } else {
                None
            });
            segments.push(file);
        }
        #[allow(unused_mut)]
        let mut queue = Self {
            path,
            segments,
            maps,
            entries,
            pending: Vec::new(),
            buffer_limit: 0,
            segment_entries,
            byte_offset_names,
            #[cfg(feature = "rocksdb")]
            rocks: None,
        };
        #[cfg(feature = "rocksdb")]
        if matches!(
            std::env::var("MQ_ROCKSDB_CQ").as_deref(),
            Ok("1") | Ok("true")
        ) {
            if let Err(err) = queue.enable_rocks() {
                eprintln!("cannot open RocksDB CQ mirror: {err}");
            }
        }
        Ok(queue)
    }

    /// Open the optional RocksDB CQ mirror. 打开可选的 RocksDB CQ 镜像。
    #[cfg(feature = "rocksdb")]
    pub fn enable_rocks(&mut self) -> Result<()> {
        let db = crate::rocks_cq::RocksCq::open(&std::path::PathBuf::from(format!(
            "{}.rocksdb",
            self.path.display()
        )))?;
        self.rocks = Some(db);
        Ok(())
    }

    /// Entries mirrored into RocksDB, in offset order. RocksDB 镜像条目。
    #[cfg(feature = "rocksdb")]
    pub fn rocks_entries(&self) -> Result<Vec<(u64, Vec<u8>)>> {
        match &self.rocks {
            Some(db) => db.entries(),
            None => Ok(Vec::new()),
        }
    }

    /// Entry count including the RocksDB mirror.
    #[cfg(feature = "rocksdb")]
    fn effective_entries(&self) -> Result<u64> {
        #[cfg(feature = "rocksdb")]
        if let Some(db) = &self.rocks {
            if let Some((last, _)) = db.entries()?.last() {
                return Ok(self.entries.max(last + 1));
            }
        }
        Ok(self.entries)
    }

    /// Read one entry from file/mmap, falling back to RocksDB.
    #[cfg(feature = "rocksdb")]
    fn read_index(&mut self, index: u64) -> Result<Option<CqEntry>> {
        let segment = (index / self.segment_entries) as usize;
        let offset = (index % self.segment_entries) * CQ_ENTRY_LEN as u64;
        if let Some(map) = self.maps.get(segment).and_then(|map| map.as_ref()) {
            if (offset as usize + CQ_ENTRY_LEN) <= map.len() {
                let start = offset as usize;
                let bytes = &map[start..start + CQ_ENTRY_LEN];
                if bytes.iter().any(|byte| *byte != 0) {
                    return Ok(Some(CqEntry {
                        commitlog_offset: i64::from_be_bytes(bytes[0..8].try_into().unwrap()),
                        msg_size: i32::from_be_bytes(bytes[8..12].try_into().unwrap()),
                        tag_hash: i64::from_be_bytes(bytes[12..20].try_into().unwrap()),
                    }));
                }
            }
        }
        if let Some(file) = self.segments.get_mut(segment) {
            let mut buf = [0u8; CQ_ENTRY_LEN];
            if file.seek(SeekFrom::Start(offset)).is_ok()
                && file.read_exact(&mut buf).is_ok()
                && buf.iter().any(|byte| *byte != 0)
            {
                return Ok(Some(CqEntry {
                    commitlog_offset: i64::from_be_bytes(buf[0..8].try_into().unwrap()),
                    msg_size: i32::from_be_bytes(buf[8..12].try_into().unwrap()),
                    tag_hash: i64::from_be_bytes(buf[12..20].try_into().unwrap()),
                }));
            }
        }
        #[cfg(feature = "rocksdb")]
        if let Some(db) = &self.rocks {
            if let Some(raw) = db.get(index)? {
                if raw.len() == CQ_ENTRY_LEN {
                    return Ok(Some(CqEntry {
                        commitlog_offset: i64::from_be_bytes(raw[0..8].try_into().unwrap()),
                        msg_size: i32::from_be_bytes(raw[8..12].try_into().unwrap()),
                        tag_hash: i64::from_be_bytes(raw[12..20].try_into().unwrap()),
                    }));
                }
            }
        }
        Ok(None)
    }

    pub fn len(&self) -> u64 {
        self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    /// Enable small in-memory write-behind for append-heavy stores. Pending
    /// entries are flushed on threshold, read, sync, truncate and drop.
    pub fn set_buffer_limit(&mut self, limit: usize) {
        self.buffer_limit = limit;
    }

    /// Positional write (pwrite): appends never have to seek the shared file
    /// cursor, so concurrent reads on the same ConsumeQueue cannot move the
    /// append offset. 与 RocketMQ MappedFile.appendMessage 的定位写一致。
    fn write_at(file: &File, offset: u64, buf: &[u8]) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            let mut written = 0usize;
            while written < buf.len() {
                match file.write_at(&buf[written..], offset + written as u64) {
                    Ok(0) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::WriteZero,
                            "failed to write whole ConsumeQueue entry",
                        )
                        .into());
                    }
                    Ok(n) => written += n,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(err) => return Err(err.into()),
                }
            }
            Ok(())
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut written = 0usize;
            while written < buf.len() {
                match file.seek_write(&buf[written..], offset + written as u64) {
                    Ok(0) => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::WriteZero,
                            "failed to write whole ConsumeQueue entry",
                        )
                        .into());
                    }
                    Ok(n) => written += n,
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(err) => return Err(err.into()),
                }
            }
            Ok(())
        }
        #[cfg(not(any(unix, windows)))]
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = file.try_clone()?;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(buf)?;
            Ok(())
        }
    }

    pub fn append(&mut self, entry: CqEntry) -> Result<u64> {
        if self.buffer_limit > 0 && self.entries >= 1024 {
            let index = self.entries;
            self.pending.push(entry);
            self.entries += 1;
            if self.pending.len() >= self.buffer_limit {
                self.flush_pending()?;
            }
            return Ok(index);
        }
        let index = self.entries;
        #[cfg(feature = "rocksdb")]
        if let Some(rocks) = &self.rocks {
            let mut raw = [0u8; CQ_ENTRY_LEN];
            raw[0..8].copy_from_slice(&entry.commitlog_offset.to_be_bytes());
            raw[8..12].copy_from_slice(&entry.msg_size.to_be_bytes());
            raw[12..20].copy_from_slice(&entry.tag_hash.to_be_bytes());
            rocks.put(index, &raw)?;
        }
        let segment = (self.entries / self.segment_entries) as usize;
        while self.segments.len() <= segment {
            let path = self.segment_path(self.segments.len());
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            self.segments.push(file);
            self.maps.push(None);
        }
        let offset = (index % self.segment_entries) * CQ_ENTRY_LEN as u64;
        let mut buf = [0u8; CQ_ENTRY_LEN];
        buf[0..8].copy_from_slice(&entry.commitlog_offset.to_be_bytes());
        buf[8..12].copy_from_slice(&entry.msg_size.to_be_bytes());
        buf[12..20].copy_from_slice(&entry.tag_hash.to_be_bytes());
        Self::write_at(&self.segments[segment], offset, &buf)?;
        self.maps[segment] = None;
        self.entries += 1;
        Ok(index)
    }

    /// Truncate the queue to the first `keep` entries, removing later segment
    /// files and shrinking the last kept segment. Used by compaction/recovery.
    /// 把队列截断到前 `keep` 条，删除后续段文件并缩短最后一个保留段；用于压缩/恢复。
    pub fn truncate_to(&mut self, keep: u64) -> Result<()> {
        if keep >= self.entries {
            return Ok(());
        }
        self.flush_pending()?;
        let existing_segments = self.segments.len();
        let segment_entries = self.segment_entries;
        self.maps.clear();
        self.segments.clear();
        let keep_segments = keep.div_ceil(segment_entries) as usize;
        for index in keep_segments..existing_segments {
            let path = self.segment_path(index);
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        if keep > 0 {
            let last_index = ((keep - 1) / segment_entries) as usize;
            let in_segment = (keep - 1) % segment_entries + 1;
            let path = self.segment_path(last_index);
            let file = OpenOptions::new().write(true).open(&path)?;
            file.set_len(in_segment * CQ_ENTRY_LEN as u64)?;
        }
        for index in 0..keep_segments {
            let path = self.segment_path(index);
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            self.segments.push(file);
            self.maps.push(None);
        }
        self.entries = keep;
        Ok(())
    }

    pub fn append_batch(&mut self, entries: &[CqEntry]) -> Result<Vec<u64>> {
        if self.buffer_limit > 0 && self.entries >= 1024 {
            let mut offsets = Vec::with_capacity(entries.len());
            for entry in entries {
                offsets.push(self.append(*entry)?);
            }
            return Ok(offsets);
        }
        let mut offsets = Vec::with_capacity(entries.len());
        let mut done = 0usize;
        while done < entries.len() {
            let index = self.entries;
            let segment = (index / self.segment_entries) as usize;
            while self.segments.len() <= segment {
                let path = self.segment_path(self.segments.len());
                let file = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(path)?;
                self.segments.push(file);
                self.maps.push(None);
            }
            let in_segment = (self.segment_entries - index % self.segment_entries) as usize;
            let take = (entries.len() - done).min(in_segment);
            let offset = (index % self.segment_entries) * CQ_ENTRY_LEN as u64;
            let mut buf = Vec::with_capacity(take * CQ_ENTRY_LEN);
            for (i, entry) in entries[done..done + take].iter().enumerate() {
                buf.extend_from_slice(&entry.commitlog_offset.to_be_bytes());
                buf.extend_from_slice(&entry.msg_size.to_be_bytes());
                buf.extend_from_slice(&entry.tag_hash.to_be_bytes());
                offsets.push(index + i as u64);
            }
            Self::write_at(&self.segments[segment], offset, &buf)?;
            self.maps[segment] = None;
            self.entries += take as u64;
            done += take;
        }
        Ok(offsets)
    }

    /// Write buffered CQ entries to their segment files.
    pub fn flush_pending(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending);
        let base = self.entries - pending.len() as u64;
        if let Err(err) = self.write_entries(base, &pending) {
            self.pending = pending;
            return Err(err);
        }
        Ok(())
    }

    fn write_entries(&mut self, base: u64, entries: &[CqEntry]) -> Result<()> {
        #[cfg(feature = "rocksdb")]
        if let Some(rocks) = &self.rocks {
            for (i, entry) in entries.iter().enumerate() {
                let mut raw = [0u8; CQ_ENTRY_LEN];
                raw[0..8].copy_from_slice(&entry.commitlog_offset.to_be_bytes());
                raw[8..12].copy_from_slice(&entry.msg_size.to_be_bytes());
                raw[12..20].copy_from_slice(&entry.tag_hash.to_be_bytes());
                rocks.put(base + i as u64, &raw)?;
            }
        }
        let mut done = 0usize;
        let mut index = base;
        while done < entries.len() {
            let segment = (index / self.segment_entries) as usize;
            while self.segments.len() <= segment {
                let path = self.segment_path(self.segments.len());
                let file = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(path)?;
                self.segments.push(file);
                self.maps.push(None);
            }
            let in_segment = (self.segment_entries - index % self.segment_entries) as usize;
            let take = (entries.len() - done).min(in_segment);
            let offset = (index % self.segment_entries) * CQ_ENTRY_LEN as u64;
            let mut buf = Vec::with_capacity(take * CQ_ENTRY_LEN);
            for entry in &entries[done..done + take] {
                buf.extend_from_slice(&entry.commitlog_offset.to_be_bytes());
                buf.extend_from_slice(&entry.msg_size.to_be_bytes());
                buf.extend_from_slice(&entry.tag_hash.to_be_bytes());
            }
            Self::write_at(&self.segments[segment], offset, &buf)?;
            self.maps[segment] = None;
            done += take;
            index += take as u64;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.flush_pending()?;
        for file in &mut self.segments {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Truncate all segments and remove rotated files.
    pub fn truncate(&mut self) -> Result<()> {
        self.pending.clear();
        let extra = self.segments.len();
        self.segments.clear();
        self.maps.clear();
        for index in 1..extra {
            let _ = std::fs::remove_file(self.segment_path(index));
            let _ = std::fs::remove_file(cq_legacy_path(&self.path, index));
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.segment_path(0))?;
        file.set_len(0)?;
        self.segments.push(file);
        self.maps.push(None);
        self.entries = 0;
        Ok(())
    }

    /// Drop the first `count` entries, deleting whole segments where possible.
    pub fn drop_prefix(&mut self, count: u64) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        if count >= self.entries {
            return self.truncate();
        }
        self.flush_pending()?;
        if !count.is_multiple_of(self.segment_entries) {
            let remaining = self.read(count, usize::MAX)?;
            self.truncate()?;
            for entry in remaining {
                self.append(entry)?;
            }
            return Ok(());
        }
        let drop_segments = (count / self.segment_entries) as usize;
        if drop_segments > 0 {
            let old_count = self.segments.len();
            self.segments.clear();
            for index in 0..drop_segments {
                let _ = std::fs::remove_file(self.segment_path(index));
                let _ = std::fs::remove_file(cq_legacy_path(&self.path, index));
            }
            for index in drop_segments..old_count {
                let modern = self.segment_path(index);
                let legacy = cq_legacy_path(&self.path, index);
                let from = if modern.exists() { modern } else { legacy };
                let to_index = index - drop_segments;
                let to = self.segment_path(to_index);
                std::fs::rename(from, to)?;
            }
            self.reopen_segments()?;
            self.entries = self
                .entries
                .saturating_sub(drop_segments as u64 * self.segment_entries);
        }
        Ok(())
    }

    fn reopen_segments(&mut self) -> Result<()> {
        let mut segments = Vec::new();
        let mut maps = Vec::new();
        for index in 0..100_000usize {
            let modern = self.segment_path(index);
            let legacy = cq_legacy_path(&self.path, index);
            let path = if modern.exists() {
                modern
            } else if legacy.exists() {
                legacy
            } else if index == 0 {
                modern
            } else {
                break;
            };
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(path)?;
            let file_len = file.metadata()?.len();
            maps.push(if file_len > 0 {
                Some(unsafe { Mmap::map(&file)? })
            } else {
                None
            });
            segments.push(file);
        }
        self.segments = segments;
        self.maps = maps;
        Ok(())
    }

    #[cfg(not(feature = "rocksdb"))]
    pub fn read(&mut self, start: u64, max: usize) -> Result<Vec<CqEntry>> {
        self.flush_pending()?;
        if start >= self.entries || max == 0 {
            return Ok(Vec::new());
        }
        let count = ((self.entries - start) as usize).min(max);
        let mut out = Vec::with_capacity(count);
        let mut index = start;
        let mut remaining = count;
        let mut buf = [0u8; CQ_ENTRY_LEN];
        while remaining > 0 {
            let segment = (index / self.segment_entries) as usize;
            let offset = (index % self.segment_entries) * CQ_ENTRY_LEN as u64;
            let in_segment = (self.segment_entries - index % self.segment_entries) as usize;
            let take = remaining.min(in_segment);
            let needed = offset + take as u64 * CQ_ENTRY_LEN as u64;
            let mapped = self
                .maps
                .get(segment)
                .and_then(|map| map.as_ref())
                .filter(|map| map.len() as u64 >= needed);
            if let Some(map) = mapped {
                for i in 0..take {
                    let start = offset as usize + i * CQ_ENTRY_LEN;
                    out.push(CqEntry {
                        commitlog_offset: i64::from_be_bytes(
                            map[start..start + 8].try_into().unwrap(),
                        ),
                        msg_size: i32::from_be_bytes(
                            map[start + 8..start + 12].try_into().unwrap(),
                        ),
                        tag_hash: i64::from_be_bytes(
                            map[start + 12..start + 20].try_into().unwrap(),
                        ),
                    });
                }
            } else {
                let file = self
                    .segments
                    .get_mut(segment)
                    .ok_or_else(|| MqError::Store(format!("missing CQ segment {segment}")))?;
                file.seek(SeekFrom::Start(offset))?;
                for _ in 0..take {
                    file.read_exact(&mut buf)?;
                    out.push(CqEntry {
                        commitlog_offset: i64::from_be_bytes(buf[0..8].try_into().unwrap()),
                        msg_size: i32::from_be_bytes(buf[8..12].try_into().unwrap()),
                        tag_hash: i64::from_be_bytes(buf[12..20].try_into().unwrap()),
                    });
                }
            }
            index += take as u64;
            remaining -= take;
        }
        Ok(out)
    }

    #[cfg(feature = "rocksdb")]
    pub fn read(&mut self, start: u64, max: usize) -> Result<Vec<CqEntry>> {
        self.flush_pending()?;
        let entries = self.effective_entries()?;
        if start >= entries || max == 0 {
            return Ok(Vec::new());
        }
        let count = ((entries - start) as usize).min(max);
        let mut out = Vec::with_capacity(count);
        for index in start..start + count as u64 {
            let Some(entry) = self.read_index(index)? else {
                break;
            };
            out.push(entry);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod throttle_tests {
    use super::{set_cold_read_bytes_per_second, throttle_cold_read};

    #[test]
    fn throttles_to_the_configured_rate() {
        set_cold_read_bytes_per_second(10_000);
        let start = std::time::Instant::now();
        throttle_cold_read(5_000);
        throttle_cold_read(5_000);
        throttle_cold_read(5_000);
        let elapsed = start.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(800),
            "{elapsed:?}"
        );
        set_cold_read_bytes_per_second(0);
    }
}

#[cfg(all(test, feature = "rocksdb"))]
mod rocks_mirror_tests {
    use super::{ConsumeQueue, CqEntry};

    #[test]
    fn appends_are_mirrored_into_rocksdb() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-rocks-mirror-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut cq = ConsumeQueue::open(dir.join("0")).unwrap();
        cq.enable_rocks().unwrap();
        cq.append(CqEntry {
            commitlog_offset: 100,
            msg_size: 42,
            tag_hash: 7,
        })
        .unwrap();
        let entries = cq.rocks_entries().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].0, 0);
        assert_eq!(entries[0].1.len(), 20);
        assert_eq!(
            i64::from_be_bytes(entries[0].1[0..8].try_into().unwrap()),
            100
        );
        drop(cq);

        // Remove the file CQ segments; reads must fall back to RocksDB.
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            if entry.path().is_file() {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }
        let mut cq = ConsumeQueue::open(dir.join("0")).unwrap();
        cq.enable_rocks().unwrap();
        let read = cq.read(0, 10).unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0].commitlog_offset, 100);
        drop(cq);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_preallocated_rocketmq_segments() {
        let dir = std::env::temp_dir().join(format!(
            "mq-store-rocketmq-read-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut data = vec![0u8; 4096];
        // Two back-to-back records: TOTALSIZE is all read_at needs.
        for index in 0..2usize {
            let base = index * 64;
            data[base..base + 4].copy_from_slice(&64i32.to_be_bytes());
        }
        std::fs::write(dir.join("00000000000000000000"), &data).unwrap();

        let mut log =
            CommitLog::open_dir_unrecovered_with_format(&dir, 1024 * 1024, RecordFormat::RocketMq)
                .expect("open");
        assert_eq!(log.read_at(0).expect("first").len(), 64);
        assert_eq!(log.read_at(64).expect("second").len(), 64);
        assert!(log.read_at(128).is_err() || log.read_at(128).expect("tail").len() == 64);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("mq-rust-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn rocketmq_format_writes_raw_back_to_back_records() {
        let dir = temp_dir("rocketmq-format");
        let mut log =
            CommitLog::open_dir_with_format(&dir, 1024 * 1024, RecordFormat::RocketMq).unwrap();
        let payloads: Vec<Vec<u8>> = (0..3)
            .map(|index| {
                let mut payload = vec![0u8; 40];
                payload[0..4].copy_from_slice(&(40i32).to_be_bytes());
                payload[4] = index as u8;
                payload
            })
            .collect();
        for (index, payload) in payloads.iter().enumerate() {
            let result = log.append(payload).unwrap();
            assert_eq!(result.wrote, payload.len());
            assert_eq!(result.physical_offset, (index * 40) as u64);
        }
        log.sync().unwrap();
        let path = dir.join("00000000000000000000");
        let bytes = std::fs::read(&path).unwrap();
        let expected: Vec<u8> = payloads.iter().flatten().copied().collect();
        assert_eq!(
            &bytes[..expected.len()],
            &expected[..],
            "no MQR1 header may wrap the records"
        );
        assert_eq!(
            i32::from_be_bytes(bytes[0..4].try_into().unwrap()),
            40,
            "file starts with the message TOTALSIZE"
        );
        assert_eq!(bytes.len(), 1024 * 1024, "segment is preallocated");
        drop(log);

        let mut reopened =
            CommitLog::open_dir_with_format(&dir, 1024 * 1024, RecordFormat::RocketMq).unwrap();
        assert_eq!(reopened.scan().unwrap(), payloads);
        let mut next = vec![0u8; 40];
        next[0..4].copy_from_slice(&(40i32).to_be_bytes());
        next[4] = 9;
        let appended = reopened.append(&next).unwrap();
        assert_eq!(appended.physical_offset, 120);
        assert_eq!(reopened.read_at(0).unwrap(), payloads[0]);
        assert_eq!(reopened.read_at(120).unwrap(), next);
    }

    #[test]
    fn rocketmq_format_rejects_payload_without_totalsize() {
        let dir = temp_dir("rocketmq-format-bad");
        let mut log =
            CommitLog::open_dir_with_format(&dir, 1024 * 1024, RecordFormat::RocketMq).unwrap();
        // Too short to carry a TOTALSIZE.
        assert!(log.append(b"short").is_err());
        // Declared size must match the payload length.
        let mut wrong = vec![0u8; 32];
        wrong[0..4].copy_from_slice(&(64i32).to_be_bytes());
        assert!(log.append(&wrong).is_err());
        assert!(log.scan().unwrap().is_empty());
    }

    #[test]
    fn rocketmq_format_preallocates_and_rotates_segments() {
        let dir = temp_dir("rocketmq-prealloc");
        let mut log = CommitLog::open_dir_with_format(&dir, 4096, RecordFormat::RocketMq).unwrap();
        let first = dir.join("00000000000000000000");
        assert_eq!(std::fs::metadata(&first).unwrap().len(), 4096);
        let head = std::fs::read(&first).unwrap();
        assert_eq!(
            u32::from_be_bytes(head[0..4].try_into().unwrap()),
            BLANK_MAGIC,
            "a fresh segment starts with the blank marker"
        );
        // 100-byte records: 40 fit exactly, the 41st rotates to a new segment.
        for index in 0..40 {
            let mut payload = vec![0u8; 100];
            payload[0..4].copy_from_slice(&(100i32).to_be_bytes());
            payload[4] = index as u8;
            assert_eq!(
                log.append(&payload).unwrap().physical_offset,
                (index * 100) as u64
            );
        }
        let mut payload = vec![0u8; 100];
        payload[0..4].copy_from_slice(&(100i32).to_be_bytes());
        payload[4] = 40;
        assert_eq!(log.append(&payload).unwrap().physical_offset, 4096);
        // The first segment's written tail is marked blank for RocketMQ readers.
        let first_tail = std::fs::read(&first).unwrap();
        assert_eq!(
            u32::from_be_bytes(first_tail[4000..4004].try_into().unwrap()),
            BLANK_MAGIC,
            "the byte after the last record is the blank marker"
        );
        let second = dir.join("00000000000000004096");
        assert!(
            second.exists(),
            "rotated segment keeps the byte-offset name"
        );
        assert_eq!(std::fs::metadata(&second).unwrap().len(), 4096);
        let second_head = std::fs::read(&second).unwrap();
        assert_eq!(
            i32::from_be_bytes(second_head[0..4].try_into().unwrap()),
            100,
            "the rotated segment holds the record that did not fit"
        );
        drop(log);

        let mut reopened =
            CommitLog::open_dir_with_format(&dir, 4096, RecordFormat::RocketMq).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 41);
        let mut next = vec![0u8; 100];
        next[0..4].copy_from_slice(&(100i32).to_be_bytes());
        next[4] = 99;
        assert_eq!(reopened.append(&next).unwrap().physical_offset, 4196);
    }

    #[test]
    fn consume_queue_byte_offset_names_match_rocketmq() {
        let dir = temp_dir("cq-byte-names");
        let path = dir
            .join("cq")
            .join("orders")
            .join("0")
            .join("00000000000000000000");
        let mut cq = ConsumeQueue::open_with_segment_naming(&path, 4, true).unwrap();
        for index in 0..5i64 {
            cq.append(CqEntry {
                commitlog_offset: index * 100,
                msg_size: 100,
                tag_hash: 0,
            })
            .unwrap();
        }
        cq.sync().unwrap();
        let queue_dir = path.parent().unwrap();
        // 4 entries per segment × 20 bytes = the second segment starts at 80.
        assert!(
            queue_dir.join("00000000000000000080").exists(),
            "RocketMQ names CQ segments by byte offset"
        );
        assert!(!queue_dir.join("00000000000000000004").exists());

        let reopened = ConsumeQueue::open_with_segment_naming(&path, 4, true).unwrap();
        assert_eq!(reopened.len(), 5);
        // The legacy entry-index mode still finds byte-offset named files.
        let legacy = ConsumeQueue::open_with_segment(&path, 4).unwrap();
        assert_eq!(legacy.len(), 5);
    }

    #[test]
    fn commitlog_trim_prefix_keeps_offsets() {
        let dir = temp_dir("commitlog-trim");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        let freed = log.trim_prefix(offsets[6]).unwrap();
        assert!(freed > 0);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[0]).is_err());
        assert_eq!(log.read_at(offsets[6]).unwrap(), vec![6u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 4);
        let new_offset = log.append(&[99u8; 20]).unwrap().physical_offset;
        assert_eq!(new_offset, before_len);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 5);
        assert_eq!(reopened.read_at(new_offset).unwrap(), vec![99u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_legacy_third_segment() {
        let dir = temp_dir("commitlog-partial-legacy-third");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        let freed = log.trim_prefix(offsets[5]).unwrap();
        assert_eq!(freed, offsets[5]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[4]).is_err());
        assert_eq!(log.read_at(offsets[5]).unwrap(), vec![5u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 5);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 5);
        assert_eq!(reopened.read_at(offsets[5]).unwrap(), vec![5u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_third_segment() {
        let dir = temp_dir("commitlog-partial-third");
        let mut log = CommitLog::open_dir(&dir, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        // offsets[5]=160 is inside the third 64B segment (128..192).
        let freed = log.trim_prefix(offsets[5]).unwrap();
        assert_eq!(freed, offsets[5]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[4]).is_err());
        assert_eq!(log.read_at(offsets[5]).unwrap(), vec![5u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 5);
        drop(log);
        let mut reopened = CommitLog::open_dir(&dir, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 5);
        assert_eq!(reopened.read_at(offsets[5]).unwrap(), vec![5u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_legacy_second_segment() {
        let dir = temp_dir("commitlog-partial-legacy");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        let freed = log.trim_prefix(offsets[3]).unwrap();
        assert_eq!(freed, offsets[3]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[0]).is_err());
        assert!(log.read_at(offsets[2]).is_err());
        assert_eq!(log.read_at(offsets[3]).unwrap(), vec![3u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 7);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 7);
        assert_eq!(reopened.read_at(offsets[3]).unwrap(), vec![3u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_second_segment() {
        let dir = temp_dir("commitlog-partial-second");
        let mut log = CommitLog::open_dir(&dir, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        // offsets[3] = 96 is inside the second 64B segment (64..128).
        let freed = log.trim_prefix(offsets[3]).unwrap();
        assert_eq!(freed, offsets[3]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[0]).is_err());
        assert!(log.read_at(offsets[2]).is_err());
        assert_eq!(log.read_at(offsets[3]).unwrap(), vec![3u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 7);
        drop(log);
        let mut reopened = CommitLog::open_dir(&dir, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 7);
        assert_eq!(reopened.read_at(offsets[3]).unwrap(), vec![3u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_first_of_many_segments() {
        let dir = temp_dir("commitlog-partial-multi");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        let freed = log.trim_prefix(offsets[1]).unwrap();
        assert_eq!(freed, offsets[1]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[0]).is_err());
        assert_eq!(log.read_at(offsets[1]).unwrap(), vec![1u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 9);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 9);
        assert_eq!(reopened.read_at(offsets[1]).unwrap(), vec![1u8; 20]);
    }

    #[test]
    fn commitlog_partial_trim_single_segment() {
        let dir = temp_dir("commitlog-partial-trim");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 4096).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            offsets.push(log.append(&[i as u8; 20]).unwrap().physical_offset);
        }
        let before_len = log.len();
        let freed = log.trim_prefix(offsets[6]).unwrap();
        assert_eq!(freed, offsets[6]);
        assert_eq!(log.len(), before_len);
        assert!(log.read_at(offsets[0]).is_err());
        assert_eq!(log.read_at(offsets[6]).unwrap(), vec![6u8; 20]);
        assert_eq!(log.scan().unwrap().len(), 4);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 4096).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 4);
        assert_eq!(reopened.read_at(offsets[6]).unwrap(), vec![6u8; 20]);
    }

    #[test]
    fn rocketmq_default_layout_constants() {
        assert_eq!(DEFAULT_COMMITLOG_SEGMENT_BYTES, 1024 * 1024 * 1024);
        assert_eq!(CQ_SEGMENT_ENTRIES, 300_000);
    }

    #[test]
    fn commitlog_open_dir_migrates_legacy_layout() {
        let dir = temp_dir("commitlog-migrate");
        let path = dir.join("commitlog");
        let expected;
        {
            let mut log = CommitLog::open_with_segment(&path, 32).unwrap();
            for i in 0..6 {
                log.append(format!("payload-{i}").as_bytes()).unwrap();
            }
            expected = log.scan().unwrap();
            assert!(dir.join("commitlog.1").exists());
        }
        assert!(path.is_file());
        let mut log = CommitLog::open_dir(&path, 32).unwrap();
        assert!(path.is_dir());
        assert!(path.join("00000000000000000000").exists());
        assert_eq!(log.scan().unwrap(), expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn commitlog_rotates_segments() {
        let dir = temp_dir("commitlog-segments");
        let path = dir.join("commitlog");
        let mut log = CommitLog::open_with_segment(&path, 64).unwrap();
        let mut offsets = Vec::new();
        for i in 0..10 {
            let payload = vec![i as u8; 20];
            offsets.push(log.append(&payload).unwrap().physical_offset);
        }
        assert!(dir.join("commitlog.1").exists());
        for (i, offset) in offsets.iter().enumerate() {
            assert_eq!(log.read_at(*offset).unwrap(), vec![i as u8; 20]);
        }
        assert_eq!(log.scan().unwrap().len(), 10);
        drop(log);
        let mut reopened = CommitLog::open_with_segment(&path, 64).unwrap();
        assert_eq!(reopened.scan().unwrap().len(), 10);
    }

    #[test]
    fn commitlog_append_and_read() {
        let dir = temp_dir("commitlog");
        let mut log = CommitLog::open(dir.join("commitlog")).unwrap();
        let a = log.append(b"first").unwrap();
        let b = log.append(b"second").unwrap();
        assert_eq!(log.read_at(a.physical_offset).unwrap(), b"first");
        assert_eq!(log.read_at(b.physical_offset).unwrap(), b"second");
        assert_eq!(log.len(), (a.wrote + b.wrote) as u64);
    }

    #[test]
    fn commitlog_append_batch() {
        let dir = temp_dir("commitlog-batch");
        let mut log = CommitLog::open(dir.join("commitlog")).unwrap();
        let results = log
            .append_batch(&[b"one".to_vec(), b"two".to_vec(), b"three".to_vec()])
            .unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(log.read_at(results[0].physical_offset).unwrap(), b"one");
        assert_eq!(log.read_at(results[1].physical_offset).unwrap(), b"two");
        assert_eq!(log.read_at(results[2].physical_offset).unwrap(), b"three");
    }

    #[test]
    fn commitlog_recovery_truncates_bad_tail() {
        let dir = temp_dir("recover");
        let path = dir.join("commitlog");
        {
            let mut log = CommitLog::open(&path).unwrap();
            log.append(b"ok-1").unwrap();
            log.append(b"ok-2").unwrap();
        }
        // Append a partial record without a valid header.
        let mut f = OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(&[0x00, 0x01, 0x02]).unwrap();
        drop(f);

        let mut log = CommitLog::open_unrecovered(&path).unwrap();
        let report = log.recover().unwrap();
        assert!(report.truncated);
        assert_eq!(report.records, 2);
        assert!(log.read_at(0).is_ok());
    }

    #[test]
    fn consumequeue_drop_prefix_unaligned() {
        let dir = temp_dir("cq-drop-unaligned");
        let path = dir.join("0.cq");
        let mut cq = ConsumeQueue::open_with_segment(&path, 4).unwrap();
        for i in 0..10 {
            cq.append(CqEntry {
                commitlog_offset: i,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
        }
        cq.drop_prefix(5).unwrap();
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(entries[0].commitlog_offset, 5);
        assert_eq!(entries[4].commitlog_offset, 9);
    }

    #[test]
    fn consumequeue_drop_prefix_across_segments() {
        let dir = temp_dir("cq-drop");
        let path = dir.join("0.cq");
        let mut cq = ConsumeQueue::open_with_segment(&path, 4).unwrap();
        for i in 0..10i64 {
            cq.append(CqEntry {
                commitlog_offset: i,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
        }
        cq.drop_prefix(4).unwrap();
        assert_eq!(cq.len(), 6);
        let read = cq.read(0, 6).unwrap();
        assert_eq!(read.len(), 6);
        assert_eq!(read[0].commitlog_offset, 4);
        assert_eq!(read[5].commitlog_offset, 9);
    }

    #[test]
    fn consumequeue_migrates_legacy_layout() {
        let dir = temp_dir("cq-migrate");
        let legacy = dir.join("topic").join("0.cq");
        std::fs::create_dir_all(legacy.parent().unwrap()).unwrap();
        let mut offset = 0i64;
        for (index, count) in [4usize, 4, 2].into_iter().enumerate() {
            let mut bytes = Vec::new();
            for _ in 0..count {
                bytes.extend_from_slice(&offset.to_be_bytes());
                bytes.extend_from_slice(&1i32.to_be_bytes());
                bytes.extend_from_slice(&0i64.to_be_bytes());
                offset += 1;
            }
            let path = if index == 0 {
                legacy.clone()
            } else {
                PathBuf::from(format!("{}.{}", legacy.display(), index))
            };
            std::fs::write(path, bytes).unwrap();
        }
        let modern = dir.join("topic").join("0").join("00000000000000000000");
        let mut cq = ConsumeQueue::open_with_segment(&modern, 4).unwrap();
        assert_eq!(cq.len(), 10);
        assert_eq!(cq.read(8, 2).unwrap()[1].commitlog_offset, 9);
        assert!(!legacy.exists());
        assert!(modern.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn consumequeue_reads_from_mmap_after_reopen() {
        let dir = temp_dir("cq-mmap");
        let path = dir.join("0.cq");
        {
            let mut cq = ConsumeQueue::open_with_segment(&path, 1024).unwrap();
            for i in 0..10i64 {
                cq.append(CqEntry {
                    commitlog_offset: i,
                    msg_size: 10,
                    tag_hash: i * 7,
                })
                .unwrap();
            }
        }
        let mut cq = ConsumeQueue::open_with_segment(&path, 1024).unwrap();
        assert!(cq.maps[0].is_some());
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 10);
        assert_eq!(entries[7].commitlog_offset, 7);
    }

    #[test]
    fn consumequeue_rotates_segments() {
        let dir = temp_dir("cq-segments");
        let path = dir.join("0.cq");
        let mut cq = ConsumeQueue::open_with_segment(&path, 4).unwrap();
        for i in 0..10i64 {
            cq.append(CqEntry {
                commitlog_offset: i,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
        }
        assert_eq!(cq.len(), 10);
        assert!(dir.join("00000000000000000004").exists());
        assert!(dir.join("00000000000000000008").exists());
        let read = cq.read(3, 5).unwrap();
        assert_eq!(read.len(), 5);
        assert_eq!(read[0].commitlog_offset, 3);
        assert_eq!(read[4].commitlog_offset, 7);
        cq.truncate().unwrap();
        assert_eq!(cq.len(), 0);
        assert!(!dir.join("00000000000000000004").exists());
        drop(cq);
        let reopened = ConsumeQueue::open(&path).unwrap();
        assert_eq!(reopened.len(), 0);
    }

    #[test]
    fn consumequeue_append_and_read() {
        let dir = temp_dir("cq");
        let mut cq = ConsumeQueue::open(dir.join("cq")).unwrap();
        cq.append(CqEntry {
            commitlog_offset: 100,
            msg_size: 32,
            tag_hash: 7,
        })
        .unwrap();
        cq.append(CqEntry {
            commitlog_offset: 200,
            msg_size: 64,
            tag_hash: 8,
        })
        .unwrap();
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].commitlog_offset, 100);
        assert_eq!(entries[1].msg_size, 64);
    }

    #[test]
    fn consumequeue_positional_append_after_read() {
        let dir = temp_dir("cq-positional");
        let mut cq = ConsumeQueue::open_with_segment(dir.join("cq"), 4).unwrap();
        for i in 0..3i64 {
            cq.append(CqEntry {
                commitlog_offset: i,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
        }
        // A read moves the shared file cursor; positional append must still
        // land at the next entry offset (including after segment rotation).
        assert_eq!(cq.read(0, 10).unwrap().len(), 3);
        for i in 3..7i64 {
            cq.append(CqEntry {
                commitlog_offset: i,
                msg_size: 1,
                tag_hash: 0,
            })
            .unwrap();
        }
        cq.append_batch(&[
            CqEntry {
                commitlog_offset: 7,
                msg_size: 1,
                tag_hash: 0,
            },
            CqEntry {
                commitlog_offset: 8,
                msg_size: 1,
                tag_hash: 0,
            },
        ])
        .unwrap();
        assert_eq!(cq.read(0, 10).unwrap().len(), 9);
        for (index, entry) in cq.read(0, 10).unwrap().into_iter().enumerate() {
            assert_eq!(entry.commitlog_offset, index as i64);
        }
    }
}

#[cfg(test)]
mod truncate_tests {
    use super::{ConsumeQueue, CqEntry};

    #[test]
    fn truncate_removes_tail_and_keeps_appending() {
        let dir = std::env::temp_dir().join(format!(
            "mq-store-cq-truncate-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let mut cq = ConsumeQueue::open(dir.join("consumequeue")).unwrap();
        for index in 0..5i64 {
            cq.append(CqEntry {
                commitlog_offset: index * 100,
                msg_size: 100,
                tag_hash: 0,
            })
            .unwrap();
        }
        assert_eq!(cq.len(), 5);
        cq.truncate_to(2).unwrap();
        assert_eq!(cq.len(), 2);
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].commitlog_offset, 100);
        cq.append(CqEntry {
            commitlog_offset: 500,
            msg_size: 100,
            tag_hash: 0,
        })
        .unwrap();
        assert_eq!(cq.len(), 3);
        let entries = cq.read(0, 10).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[2].commitlog_offset, 500);
        let _ = std::fs::remove_dir_all(dir);
    }
}
