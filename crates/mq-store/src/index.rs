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
//! The hash is CRC32C of the key in this implementation. RocketMQ's historical
//! `UtilAll.hash` differs; this file is therefore structurally compatible but
//! not byte-for-byte interoperable with a Java-created index file.

use mq_common::{MqError, Result};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const HEADER_LEN: u64 = 40;
pub const SLOT_LEN: u64 = 4;
pub const ENTRY_LEN: u64 = 20;
pub const DEFAULT_SLOT_COUNT: u32 = 5_000_000;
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
    file: File,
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
        let exists = path.exists();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        if !exists || file.metadata()?.len() < HEADER_LEN {
            file.set_len(total)?;
            write_header(&mut file, 0, 0, 0, 0, slot_count, 0)?;
        }
        let len = file.metadata()?.len();
        if len < total {
            return Err(MqError::Store(format!(
                "index file too small: {} < {}",
                len, total
            )));
        }
        let (
            begin_timestamp_ms,
            end_timestamp_ms,
            begin_phy_offset,
            end_phy_offset,
            slots,
            entries,
        ) = read_header(&mut file)?;
        if slots != slot_count {
            return Err(MqError::Store(format!(
                "index slot capacity mismatch: file={slots}, expected={slot_count}"
            )));
        }
        if entries > index_count {
            return Err(MqError::Store(format!(
                "index entry count exceeds capacity: {entries} > {index_count}"
            )));
        }
        Ok(Self {
            path,
            file,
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

    pub fn capacity(&self) -> (u32, u32) {
        (self.slot_count, self.entry_capacity)
    }

    pub fn put(&mut self, key: &str, phy_offset: i64, timestamp_ms: i64) -> Result<()> {
        if self.index_count >= self.max_entries() {
            return Err(MqError::Store("index file is full".into()));
        }
        if self.index_count == 0 {
            self.begin_timestamp_ms = timestamp_ms;
            self.begin_phy_offset = phy_offset;
        }
        let hash = crc32c::crc32c(key.as_bytes());
        let slot = (hash % self.slot_count) as u64;
        let slot_pos = HEADER_LEN + slot * SLOT_LEN;
        let next = read_u32_at(&mut self.file, slot_pos)?;
        let position = self.index_count as u64;
        let entry_pos = HEADER_LEN + self.slot_count as u64 * SLOT_LEN + position * ENTRY_LEN;
        let diff = (timestamp_ms - self.begin_timestamp_ms).clamp(0, u32::MAX as i64) as u32;
        let mut buf = [0u8; ENTRY_LEN as usize];
        buf[0..4].copy_from_slice(&hash.to_be_bytes());
        buf[4..12].copy_from_slice(&phy_offset.to_be_bytes());
        buf[12..16].copy_from_slice(&diff.to_be_bytes());
        buf[16..20].copy_from_slice(&next.to_be_bytes());
        write_at(&mut self.file, entry_pos, &buf)?;
        write_u32_at(&mut self.file, slot_pos, self.index_count + 1)?;
        self.index_count += 1;
        self.end_timestamp_ms = self.end_timestamp_ms.max(timestamp_ms);
        self.end_phy_offset = phy_offset;
        self.write_header()?;
        Ok(())
    }

    pub fn get(&mut self, key: &str, max: usize) -> Result<Vec<IndexHit>> {
        let hash = crc32c::crc32c(key.as_bytes());
        let slot = (hash % self.slot_count) as u64;
        let mut pos = read_u32_at(&mut self.file, HEADER_LEN + slot * SLOT_LEN)?;
        let mut out = Vec::new();
        let mut guard = 0u32;
        while pos != 0 && out.len() < max && guard <= self.index_count {
            let entry_pos =
                HEADER_LEN + self.slot_count as u64 * SLOT_LEN + (pos as u64 - 1) * ENTRY_LEN;
            let mut buf = [0u8; ENTRY_LEN as usize];
            read_at(&mut self.file, entry_pos, &mut buf)?;
            let stored_hash = u32::from_be_bytes(buf[0..4].try_into().unwrap());
            let phy_offset = i64::from_be_bytes(buf[4..12].try_into().unwrap());
            let diff = u32::from_be_bytes(buf[12..16].try_into().unwrap()) as i64;
            let next = u32::from_be_bytes(buf[16..20].try_into().unwrap());
            if stored_hash == hash {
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
        let from = from_ms.max(self.begin_timestamp_ms);
        let to = to_ms.min(self.end_timestamp_ms);
        let mut out = Vec::new();
        for position in 0..self.index_count {
            if out.len() >= max {
                break;
            }
            let entry_pos =
                HEADER_LEN + self.slot_count as u64 * SLOT_LEN + position as u64 * ENTRY_LEN;
            let mut buf = [0u8; ENTRY_LEN as usize];
            read_at(&mut self.file, entry_pos, &mut buf)?;
            let phy_offset = i64::from_be_bytes(buf[4..12].try_into().unwrap());
            let diff = u32::from_be_bytes(buf[12..16].try_into().unwrap()) as i64;
            let timestamp = self.begin_timestamp_ms + diff;
            if timestamp >= from && timestamp <= to {
                out.push(IndexHit {
                    phy_offset,
                    timestamp_ms: timestamp,
                });
            }
        }
        Ok(out)
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    fn max_entries(&self) -> u32 {
        self.entry_capacity
    }

    fn write_header(&mut self) -> Result<()> {
        write_header(
            &mut self.file,
            self.begin_timestamp_ms,
            self.end_timestamp_ms,
            self.begin_phy_offset,
            self.end_phy_offset,
            self.slot_count,
            self.index_count,
        )
    }
}

fn write_header(
    file: &mut File,
    begin_timestamp_ms: i64,
    end_timestamp_ms: i64,
    begin_phy_offset: i64,
    end_phy_offset: i64,
    slot_count: u32,
    index_count: u32,
) -> Result<()> {
    let mut buf = [0u8; HEADER_LEN as usize];
    buf[0..8].copy_from_slice(&begin_timestamp_ms.to_be_bytes());
    buf[8..16].copy_from_slice(&end_timestamp_ms.to_be_bytes());
    buf[16..24].copy_from_slice(&begin_phy_offset.to_be_bytes());
    buf[24..32].copy_from_slice(&end_phy_offset.to_be_bytes());
    buf[32..36].copy_from_slice(&slot_count.to_be_bytes());
    buf[36..40].copy_from_slice(&index_count.to_be_bytes());
    write_at(file, 0, &buf)
}

fn read_header(file: &mut File) -> Result<(i64, i64, i64, i64, u32, u32)> {
    let mut buf = [0u8; HEADER_LEN as usize];
    read_at(file, 0, &mut buf)?;
    Ok((
        i64::from_be_bytes(buf[0..8].try_into().unwrap()),
        i64::from_be_bytes(buf[8..16].try_into().unwrap()),
        i64::from_be_bytes(buf[16..24].try_into().unwrap()),
        i64::from_be_bytes(buf[24..32].try_into().unwrap()),
        u32::from_be_bytes(buf[32..36].try_into().unwrap()),
        u32::from_be_bytes(buf[36..40].try_into().unwrap()),
    ))
}

fn write_at(file: &mut File, offset: u64, buf: &[u8]) -> Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(buf)?;
    Ok(())
}

fn read_at(file: &mut File, offset: u64, buf: &mut [u8]) -> Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)?;
    Ok(())
}

fn read_u32_at(file: &mut File, offset: u64) -> Result<u32> {
    let mut buf = [0u8; 4];
    read_at(file, offset, &mut buf)?;
    Ok(u32::from_be_bytes(buf))
}

fn write_u32_at(file: &mut File, offset: u64, value: u32) -> Result<()> {
    write_at(file, offset, &value.to_be_bytes())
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
    fn default_layout_matches_rocketmq_size() {
        assert_eq!(DEFAULT_FILE_LEN, 420_000_040);
        assert_eq!(HEADER_LEN + 5_000_000 * 4 + 20_000_000 * 20, 420_000_040);
    }
}
