//! Tiered-storage segment index.
//! 分层存储段索引。
//!
//! The index maps CommitLog offsets to the segment that holds them. 5.x persists
//! this metadata so a restarted broker can serve cold reads without scanning
//! every segment. This module keeps a sorted, non-overlapping in-memory index with
//! JSON persistence; the broker integration and remote metadata store land later.
//! 索引把 CommitLog 位点映射到所属段。5.x 持久化该元数据，使重启后的 broker
//! 无需扫描全部段即可服务冷读。本模块提供有序、不重叠的内存索引与 JSON 持久化；
//! broker 接入与远端元数据存储后续完成。

use std::path::Path;

use serde::{Deserialize, Serialize};

/// One offloaded segment and its offset range `[start_offset, end_offset)`.
/// 一个已下沉段及其位点区间 `[start_offset, end_offset)`。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentIndexEntry {
    pub segment: String,
    pub start_offset: i64,
    pub end_offset: i64,
}

impl SegmentIndexEntry {
    pub fn new(segment: &str, start_offset: i64, end_offset: i64) -> Self {
        Self {
            segment: segment.to_string(),
            start_offset,
            end_offset,
        }
    }

    pub fn contains(&self, offset: i64) -> bool {
        offset >= self.start_offset && offset < self.end_offset
    }
}

/// Errors raised while building the index.
/// 构建索引时的错误。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum IndexError {
    #[error("segment range must be non-empty: [{start}, {end})")]
    EmptyRange { start: i64, end: i64 },
    #[error("segment range [{start}, {end}) overlaps {existing}")]
    Overlap {
        start: i64,
        end: i64,
        existing: String,
    },
    #[error("segment index io error: {0}")]
    Io(String),
    #[error("segment index json error: {0}")]
    Json(String),
}

/// Sorted, non-overlapping segment index.
/// 有序、不重叠的段索引。
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct TieredIndex {
    entries: Vec<SegmentIndexEntry>,
}

impl TieredIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a segment, keeping entries sorted and rejecting overlaps.
    /// 插入段，保持有序并拒绝区间重叠。
    pub fn insert(&mut self, entry: SegmentIndexEntry) -> Result<(), IndexError> {
        if entry.end_offset <= entry.start_offset {
            return Err(IndexError::EmptyRange {
                start: entry.start_offset,
                end: entry.end_offset,
            });
        }
        if let Some(existing) = self.entries.iter().find(|current| {
            entry.start_offset < current.end_offset && current.start_offset < entry.end_offset
        }) {
            return Err(IndexError::Overlap {
                start: entry.start_offset,
                end: entry.end_offset,
                existing: existing.segment.clone(),
            });
        }
        let position = self
            .entries
            .partition_point(|current| current.start_offset < entry.start_offset);
        self.entries.insert(position, entry);
        Ok(())
    }

    /// Segment containing `offset`, if any.
    /// 包含 `offset` 的段（如有）。
    pub fn lookup(&self, offset: i64) -> Option<&SegmentIndexEntry> {
        let position = self
            .entries
            .partition_point(|current| current.start_offset <= offset);
        self.entries
            .get(position.checked_sub(1)?)
            .filter(|entry| entry.contains(offset))
    }

    pub fn entries(&self) -> &[SegmentIndexEntry] {
        &self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Persist atomically to `path` (JSON + tmp/rename).
    /// 原子持久化到 `path`（JSON + 临时文件/rename）。
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), IndexError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| IndexError::Io(err.to_string()))?;
        }
        let payload =
            serde_json::to_vec(&self.entries).map_err(|err| IndexError::Json(err.to_string()))?;
        let tmp = path.with_extension("idx.tmp");
        std::fs::write(&tmp, payload).map_err(|err| IndexError::Io(err.to_string()))?;
        std::fs::rename(&tmp, path).map_err(|err| IndexError::Io(err.to_string()))
    }

    /// Load an index from `path`; a missing file yields an empty index.
    /// 从 `path` 加载索引；文件不存在时返回空索引。
    pub fn load(path: impl AsRef<Path>) -> Result<Self, IndexError> {
        let path = path.as_ref();
        let payload = match std::fs::read(path) {
            Ok(payload) => payload,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Self::new()),
            Err(err) => return Err(IndexError::Io(err.to_string())),
        };
        let entries: Vec<SegmentIndexEntry> =
            serde_json::from_slice(&payload).map_err(|err| IndexError::Json(err.to_string()))?;
        Ok(Self { entries })
    }
}

#[cfg(test)]
mod tests {
    use super::{IndexError, SegmentIndexEntry, TieredIndex};

    fn temp_path(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "mq-tiered-index-{tag}-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn insert_sorts_and_lookup_hits_boundaries() {
        let mut index = TieredIndex::new();
        index
            .insert(SegmentIndexEntry::new("c2", 1_000, 2_000))
            .unwrap();
        index
            .insert(SegmentIndexEntry::new("c1", 0, 1_000))
            .unwrap();
        assert_eq!(index.len(), 2);
        assert_eq!(index.entries()[0].segment, "c1");
        assert_eq!(index.lookup(0).unwrap().segment, "c1");
        assert_eq!(index.lookup(999).unwrap().segment, "c1");
        assert_eq!(index.lookup(1_000).unwrap().segment, "c2");
        assert_eq!(index.lookup(1_999).unwrap().segment, "c2");
        assert!(index.lookup(2_000).is_none());
        assert!(index.lookup(-1).is_none());
    }

    #[test]
    fn rejects_empty_and_overlapping_ranges() {
        let mut index = TieredIndex::new();
        assert!(matches!(
            index.insert(SegmentIndexEntry::new("bad", 5, 5)),
            Err(IndexError::EmptyRange { .. })
        ));
        index.insert(SegmentIndexEntry::new("c1", 0, 100)).unwrap();
        assert!(matches!(
            index.insert(SegmentIndexEntry::new("c2", 50, 150)),
            Err(IndexError::Overlap { .. })
        ));
        // Adjacent ranges are allowed.
        index
            .insert(SegmentIndexEntry::new("c2", 100, 200))
            .unwrap();
        assert_eq!(index.len(), 2);
    }

    #[test]
    fn save_and_load_roundtrip() {
        let path = temp_path("roundtrip");
        let mut index = TieredIndex::new();
        index.insert(SegmentIndexEntry::new("c1", 0, 100)).unwrap();
        index
            .insert(SegmentIndexEntry::new("c2", 100, 200))
            .unwrap();
        index.save(&path).unwrap();
        let loaded = TieredIndex::load(&path).unwrap();
        assert_eq!(loaded.entries(), index.entries());
        assert_eq!(loaded.lookup(150).unwrap().segment, "c2");
        assert!(TieredIndex::load(path.with_extension("absent"))
            .unwrap()
            .is_empty());
        let _ = std::fs::remove_file(path);
    }
}
