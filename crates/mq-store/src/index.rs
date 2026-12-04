//! RocketMQ-style fixed-size index file: header + hash slot table + index entries.
//!
//! Layout (all integers big-endian):
//!
//! ```text
//! 40-byte header:
//!   begin_timestamp: i64
//!   end_timestamp:   i64
//!   begin_phy_offset:i64
//!   end_phy_offset:  i64
//!   slot_count:      u32
//!   index_count:     u32
//! slots: slot_count * 4 bytes (1-based index position, 0 = empty)
//! entries: index_count * 20 bytes:
//!   key_hash: u32, phy_offset: i64, time_diff_ms: u32, next_index: u32
//! ```
//!
//! Default capacities match Apache RocketMQ's 400MB IndexFile:
//! 5,000,000 slots and 20,000,000 entries => 420,000,040 bytes.
//!
//! The file is accessed through `memmap2::MmapMut`, so reads/writes are direct
//! memory accesses instead of seek/read/write syscalls. The hash follows
//! RocketMQ `UtilAll.hash` (Java `String.hashCode`); slot selection uses
//! `abs(hash) % slot_count`.

use memmap2::MmapMut;
use mq_common::{MqError, Result};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

pub const HEADER_LEN: u64 = 40;
pub const SLOT_LEN: u64 = 4;
pub const ENTRY_LEN: u64 = 20;
pub const DEFAULT_SLOT_COUNT: u32 = 5_000_000;

/// RocketMQ `UtilAll.hash` equivalent: Java `String.hashCode`, 31-based over
/// UTF-16 code units with wrapping i32 arithmetic.
fn rocketmq_hash(key: &str) -> i32 {
    key.encode_utf16().fold(0i32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(unit as i32)
    })
}

fn slot_for_hash(hash: i32, slot_count: u32) -> u64 {
    i64::from(hash).unsigned_abs() % u64::from(slot_count)
}
pub const DEFAULT_INDEX_COUNT: u32 = 20_000_000;
pub const DEFAULT_FILE_LEN: u64 =
    HEADER_LEN + DEFAULT_SLOT_COUNT as u64 * SLOT_LEN + DEFAULT_INDEX_COUNT as u64 * ENTRY_LEN;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexHit {
    pub phy_offset: i64,
    pub timestamp_ms: i64,
}

pub struct IndexFile {
    path: PathBuf,
    _file: File,
    map: MmapMut,
    slot_count: u32,
    index_count: u32,
    entry_capacity: u32,
    begin_timestamp_ms: i64,
    end_timestamp_ms: i64,
    begin_phy_offset: i64,
    end_phy_offset: i64,
}

impl IndexFile {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_capacity(path, DEFAULT_SLOT_COUNT, DEFAULT_INDEX_COUNT)
    }

    /// Flush the mapping to disk. mmap writes are visible to readers immediately
    /// but only durable after this call; SYNC flush mode calls it per batch.
    pub fn flush(&self) -> Result<()> {
        self.map.flush()?;
        Ok(())
    }

    pub fn open_with_capacity(
        path: impl AsRef<Path>,
        slot_count: u32,
        index_count: u32,
    ) -> Result<Self> {
        if slot_count == 0 || index_count == 0 {
            return Err(MqError::Store("index capacity must be non-zero".into()));
        }
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let total = HEADER_LEN + slot_count as u64 * SLOT_LEN + index_count as u64 * ENTRY_LEN;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        if file.metadata()?.len() < total {
            file.set_len(total)?;
        }
        let mut map = unsafe { MmapMut::map_mut(&file)? };
        let header = read_header(&map);
        let (
            begin_timestamp_ms,
            end_timestamp_ms,
            begin_phy_offset,
            end_phy_offset,
            slots,
            entries,
        ) = header;
        if slots == 0 {
            write_header(&mut map, 0, 0, 0, 0, slot_count, 0);
            map.flush()?;
        } else if slots != slot_count {
            return Err(MqError::Store(format!(
                "index slot capacity mismatch: file={slots}, expected={slot_count}"
            )));
        }
        if entries > index_count {
            return Err(MqError::Store(format!(
                "index entry count exceeds capacity: {entries} > {index_count}"
            )));
        }
        let slot_end = HEADER_LEN as usize + slot_count as usize * SLOT_LEN as usize;
        #[cfg(unix)]
        {
            let _ = self_map_advise(&map, slot_end);
        }
        #[cfg(windows)]
        {
            let mut sum = 0u8;
            let mut pos = 0usize;
            while pos < slot_end {
                sum ^= map[pos];
                pos += 4096;
            }
            std::hint::black_box(sum);
        }
        Ok(Self {
            path,
            _file: file,
            map,
            slot_count,
            index_count: entries,
            entry_capacity: index_count,
            begin_timestamp_ms,
            end_timestamp_ms,
            begin_phy_offset,
            end_phy_offset,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> u32 {
        self.index_count
    }

    pub fn is_empty(&self) -> bool {
        self.index_count == 0
    }

    /// Last indexed physical offset and store timestamp.
    pub fn last_update(&self) -> (i64, i64) {
        (self.end_phy_offset, self.end_timestamp_ms)
    }

    pub fn capacity(&self) -> (u32, u32) {
        (self.slot_count, self.entry_capacity)
    }

    pub fn put(&mut self, key: &str, phy_offset: i64, timestamp_ms: i64) -> Result<()> {
        self.put_entry(key, phy_offset, timestamp_ms)?;
        self.write_index_header();
        Ok(())
    }

    /// Insert many keys, writing the header once at the end.
    pub fn put_many(&mut self, entries: &[(String, i64, i64)]) -> Result<()> {
        for (key, phy_offset, timestamp_ms) in entries {
            self.put_entry(key, *phy_offset, *timestamp_ms)?;
        }
        if !entries.is_empty() {
            self.write_index_header();
        }
        Ok(())
    }

    fn put_entry(&mut self, key: &str, phy_offset: i64, timestamp_ms: i64) -> Result<()> {
        if self.index_count >= self.entry_capacity {
            return Err(MqError::Store("index file is full".into()));
        }
        if self.index_count == 0 {
            self.begin_timestamp_ms = timestamp_ms;
            self.begin_phy_offset = phy_offset;
        }
        let hash = rocketmq_hash(key);
        let slot = slot_for_hash(hash, self.slot_count);
        let slot_pos = (HEADER_LEN + slot * SLOT_LEN) as usize;
        let next = u32::from_be_bytes(self.map[slot_pos..slot_pos + 4].try_into().unwrap());
        let position = self.index_count as u64;
        let entry_pos =
            (HEADER_LEN + self.slot_count as u64 * SLOT_LEN + position * ENTRY_LEN) as usize;
        let diff = (timestamp_ms - self.begin_timestamp_ms).clamp(0, u32::MAX as i64) as u32;
        self.map[entry_pos..entry_pos + 4].copy_from_slice(&(hash as u32).to_be_bytes());
        self.map[entry_pos + 4..entry_pos + 12].copy_from_slice(&phy_offset.to_be_bytes());
        self.map[entry_pos + 12..entry_pos + 16].copy_from_slice(&diff.to_be_bytes());
        self.map[entry_pos + 16..entry_pos + 20].copy_from_slice(&next.to_be_bytes());
        self.map[slot_pos..slot_pos + 4].copy_from_slice(&(self.index_count + 1).to_be_bytes());
        self.index_count += 1;
        self.end_timestamp_ms = self.end_timestamp_ms.max(timestamp_ms);
        self.end_phy_offset = phy_offset;
        Ok(())
    }

    fn write_index_header(&mut self) {
        let (begin_timestamp_ms, begin_phy_offset) =
            (self.begin_timestamp_ms, self.begin_phy_offset);
        write_header(
            &mut self.map,
            begin_timestamp_ms,
            self.end_timestamp_ms,
            begin_phy_offset,
            self.end_phy_offset,
            self.slot_count,
            self.index_count,
        );
    }

    pub fn get(&mut self, key: &str, max: usize) -> Result<Vec<IndexHit>> {
        let hash = rocketmq_hash(key);
        let slot = slot_for_hash(hash, self.slot_count);
        let slot_pos = (HEADER_LEN + slot * SLOT_LEN) as usize;
        let mut pos = u32::from_be_bytes(self.map[slot_pos..slot_pos + 4].try_into().unwrap());
        let mut out = Vec::new();
        let mut guard = 0u32;
        while pos != 0 && out.len() < max && guard <= self.index_count {
            let entry_pos = (HEADER_LEN
                + self.slot_count as u64 * SLOT_LEN
                + (pos as u64 - 1) * ENTRY_LEN) as usize;
            let stored_hash =
                u32::from_be_bytes(self.map[entry_pos..entry_pos + 4].try_into().unwrap());
            let phy_offset =
                i64::from_be_bytes(self.map[entry_pos + 4..entry_pos + 12].try_into().unwrap());
            let diff =
                u32::from_be_bytes(self.map[entry_pos + 12..entry_pos + 16].try_into().unwrap())
                    as i64;
            let next =
                u32::from_be_bytes(self.map[entry_pos + 16..entry_pos + 20].try_into().unwrap());
            if stored_hash == hash as u32 {
                out.push(IndexHit {
                    phy_offset,
                    timestamp_ms: self.begin_timestamp_ms + diff,
                });
            }
            pos = next;
            guard += 1;
        }
        Ok(out)
    }

    pub fn query_by_time(&mut self, from_ms: i64, to_ms: i64, max: usize) -> Result<Vec<IndexHit>> {
        if self.index_count == 0 || from_ms > to_ms {
            return Ok(Vec::new());
        }
        let from = from_ms.max(self.begin_timestamp_ms);
        let to = to_ms.min(self.end_timestamp_ms);
        if from > to {
            return Ok(Vec::new());
        }
        // Entries are appended in store-timestamp order; binary-search the
        // first entry at/after `from` instead of walking the whole 20M-entry
        // index on every time query.
        let mut lo = 0u32;
        let mut hi = self.index_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (_, timestamp) = self.entry_meta(mid);
            if timestamp < from {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for position in lo..self.index_count {
            if out.len() >= max {
                break;
            }
            let (phy_offset, timestamp) = self.entry_meta(position);
            if timestamp > to {
                break;
            }
            if timestamp >= from && seen.insert(phy_offset) {
                out.push(IndexHit {
                    phy_offset,
                    timestamp_ms: timestamp,
                });
            }
        }
        Ok(out)
    }

    fn entry_meta(&self, position: u32) -> (i64, i64) {
        let entry_pos =
            (HEADER_LEN + self.slot_count as u64 * SLOT_LEN + position as u64 * ENTRY_LEN) as usize;
        let phy_offset =
            i64::from_be_bytes(self.map[entry_pos + 4..entry_pos + 12].try_into().unwrap());
        let diff =
            u32::from_be_bytes(self.map[entry_pos + 12..entry_pos + 16].try_into().unwrap()) as i64;
        (phy_offset, self.begin_timestamp_ms + diff)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.map.flush()?;
        Ok(())
    }
}

fn write_header(
    map: &mut MmapMut,
    begin_timestamp_ms: i64,
    end_timestamp_ms: i64,
    begin_phy_offset: i64,
    end_phy_offset: i64,
    slot_count: u32,
    index_count: u32,
) {
    let buf = map[..HEADER_LEN as usize].as_mut();
    buf[0..8].copy_from_slice(&begin_timestamp_ms.to_be_bytes());
    buf[8..16].copy_from_slice(&end_timestamp_ms.to_be_bytes());
    buf[16..24].copy_from_slice(&begin_phy_offset.to_be_bytes());
    buf[24..32].copy_from_slice(&end_phy_offset.to_be_bytes());
    buf[32..36].copy_from_slice(&slot_count.to_be_bytes());
    buf[36..40].copy_from_slice(&index_count.to_be_bytes());
}

fn read_header(map: &MmapMut) -> (i64, i64, i64, i64, u32, u32) {
    let buf = &map[..HEADER_LEN as usize];
    (
        i64::from_be_bytes(buf[0..8].try_into().unwrap()),
        i64::from_be_bytes(buf[8..16].try_into().unwrap()),
        i64::from_be_bytes(buf[16..24].try_into().unwrap()),
        i64::from_be_bytes(buf[24..32].try_into().unwrap()),
        u32::from_be_bytes(buf[32..36].try_into().unwrap()),
        u32::from_be_bytes(buf[36..40].try_into().unwrap()),
    )
}

#[cfg(unix)]
fn self_map_advise(map: &MmapMut, len: usize) -> std::io::Result<()> {
    map.advise_range(memmap2::Advice::WillNeed, 0, len)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "mq-rust-index-{name}-{}-{}.idx",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn put_get_survives_reopen_with_collisions() {
        let path = temp_path("reopen");
        let mut index = IndexFile::open_with_capacity(&path, 4, 64).unwrap();
        for i in 0..20i64 {
            index.put(&format!("key-{i}"), i * 100, 1_000 + i).unwrap();
        }
        assert_eq!(index.len(), 20);
        for i in 0..20i64 {
            let hits = index.get(&format!("key-{i}"), 8).unwrap();
            assert!(hits.iter().any(|hit| hit.phy_offset == i * 100));
        }
        index.sync().unwrap();
        drop(index);
        let mut reopened = IndexFile::open_with_capacity(&path, 4, 64).unwrap();
        assert_eq!(reopened.len(), 20);
        let hits = reopened.get("key-7", 8).unwrap();
        assert!(hits.iter().any(|hit| hit.phy_offset == 700));
        assert_eq!(reopened.query_by_time(1_000, 1_005, 100).unwrap().len(), 6);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn put_many_reads_back_every_key() {
        let path = temp_path("put-many");
        let mut index = IndexFile::open_with_capacity(&path, 4, 64).unwrap();
        let entries = vec![
            ("alpha".to_string(), 100, 1_000),
            ("beta".to_string(), 200, 1_005),
            ("gamma".to_string(), 300, 1_010),
        ];
        index.put_many(&entries).unwrap();
        assert_eq!(index.len(), 3);
        for (key, offset, _) in &entries {
            let hits = index.get(key, 8).unwrap();
            assert!(hits.iter().any(|hit| hit.phy_offset == *offset));
        }
        assert_eq!(index.last_update(), (300, 1_010));
        drop(index);
        let reopened = IndexFile::open_with_capacity(&path, 4, 64).unwrap();
        assert_eq!(reopened.len(), 3);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn rocketmq_hash_matches_java_string_hash() {
        assert_eq!(rocketmq_hash("hello"), 99_162_322);
        assert_eq!(rocketmq_hash(""), 0);
        assert_eq!(slot_for_hash(99_162_322, 5_000_000), 4_162_322);
        assert_eq!(slot_for_hash(-1, 5_000_000), 1);
    }

    #[test]
    fn time_query_dedups_multiple_keys_for_same_message() {
        let path = temp_path("dedup");
        let mut index = IndexFile::open_with_capacity(&path, 8, 32).unwrap();
        index.put("topic#K1", 100, 1_000).unwrap();
        index.put("topic#K2", 100, 1_000).unwrap();
        index.put("topic#K3", 200, 1_000).unwrap();
        assert_eq!(index.query_by_time(1_000, 1_000, 100).unwrap().len(), 2);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn time_query_uses_timestamp_bounds() {
        let path = temp_path("time-bounds");
        let mut index = IndexFile::open_with_capacity(&path, 8, 32).unwrap();
        index.put("topic#A", 100, 1_000).unwrap();
        index.put("topic#B", 200, 2_000).unwrap();
        index.put("topic#C", 300, 3_000).unwrap();
        let hits = index.query_by_time(1_500, 2_500, 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].phy_offset, 200);
        assert_eq!(index.query_by_time(2_500, 3_500, 10).unwrap().len(), 1);
        assert!(index.query_by_time(4_000, 5_000, 10).unwrap().is_empty());
        assert_eq!(index.last_update(), (300, 3_000));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn default_layout_matches_rocketmq_size() {
        assert_eq!(DEFAULT_FILE_LEN, 420_000_040);
        assert_eq!(HEADER_LEN + 5_000_000 * 4 + 20_000_000 * 20, 420_000_040);
    }
}
