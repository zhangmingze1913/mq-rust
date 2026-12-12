//! Offload manager tying a TieredStore to the segment index.
//! 把 TieredStore 与段索引组合起来的下沉管理器。
//!
//! The broker needs two operations: move a closed local segment into the tiered
//! provider while recording its offset range, and serve a cold read by offset from
//! the provider. This manager is the in-process building block for both; the broker
//! still needs to decide *when* to offload and how to keep the local CommitLog
//! consistent.
//! broker 需要两个操作：把已关闭的本地段移入分层 provider 并记录位点区间，以及按
//! 位点从 provider 提供冷读。本管理器是二者的进程内构件；broker 仍需决定何时下沉
//! 以及如何保持本地 CommitLog 一致。

use std::path::Path;

use crate::index::{IndexError, SegmentIndexEntry, TieredIndex};
use crate::TieredStore;

/// Offload manager over a provider and an index.
/// 基于 provider 与索引的下沉管理器。
pub struct TieredManager<S: TieredStore> {
    store: S,
    index: TieredIndex,
}

impl<S: TieredStore> TieredManager<S> {
    pub fn new(store: S) -> Self {
        Self {
            store,
            index: TieredIndex::new(),
        }
    }

    pub fn with_index(store: S, index: TieredIndex) -> Self {
        Self { store, index }
    }

    pub fn index(&self) -> &TieredIndex {
        &self.index
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Copy a local segment file into the provider and record its offset range.
    /// 把本地段文件复制进 provider 并记录其位点区间。
    pub fn offload(
        &mut self,
        segment: &str,
        local_path: impl AsRef<Path>,
        start_offset: i64,
        end_offset: i64,
    ) -> Result<(), IndexError> {
        let data = std::fs::read(local_path).map_err(|err| IndexError::Io(err.to_string()))?;
        self.store
            .put(segment, &data)
            .map_err(|err| IndexError::Io(err.to_string()))?;
        self.index
            .insert(SegmentIndexEntry::new(segment, start_offset, end_offset))?;
        Ok(())
    }

    /// Serve `len` bytes starting at `offset`, or `None` when the offset is not
    /// covered by any offloaded segment.
    /// 从 `offset` 读取 `len` 字节；未被任何已下沉段覆盖时返回 `None`。
    pub fn read(&self, offset: i64, len: usize) -> Option<Vec<u8>> {
        let mut out = Vec::with_capacity(len);
        let mut current = offset;
        let mut remaining = len;
        while remaining > 0 {
            let entry = self.index.lookup(current)?;
            let data = self.store.get(&entry.segment).ok()?;
            let start = usize::try_from(current - entry.start_offset).ok()?;
            let end = start.checked_add(remaining)?.min(data.len());
            let slice = data.get(start..end)?;
            if slice.is_empty() {
                return None;
            }
            out.extend_from_slice(slice);
            current += slice.len() as i64;
            remaining -= slice.len();
        }
        Some(out)
    }

    /// Persist the index snapshot.
    /// 持久化索引快照。
    pub fn save_index(&self, path: impl AsRef<Path>) -> Result<(), IndexError> {
        self.index.save(path)
    }
}

#[cfg(test)]
mod tests {
    use super::TieredManager;
    use crate::index::{IndexError, TieredIndex};
    use crate::{PosixTieredStore, TieredStore};
    use std::io::Write;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "mq-tiered-manager-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn write_segment(dir: &std::path::Path, name: &str, bytes: &[u8]) -> std::path::PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let path = dir.join(name);
        let mut file = std::fs::File::create(&path).unwrap();
        file.write_all(bytes).unwrap();
        path
    }

    #[test]
    fn offload_and_read_across_segments() {
        let dir = temp_dir("read");
        let first = write_segment(&dir, "c1.log", b"AAAA");
        let second = write_segment(&dir, "c2.log", b"BBBB");
        let store = PosixTieredStore::new(dir.join("tiered")).unwrap();
        let mut manager = TieredManager::new(store);
        manager.offload("c1", &first, 0, 4).unwrap();
        manager.offload("c2", &second, 4, 8).unwrap();
        assert_eq!(manager.read(0, 2).unwrap(), b"AA");
        assert_eq!(manager.read(2, 4).unwrap(), b"AABB");
        assert_eq!(manager.read(6, 2).unwrap(), b"BB");
        assert!(manager.read(6, 10).is_none());
        assert!(manager.read(8, 1).is_none());
        assert!(manager.read(-1, 1).is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn overlapping_offload_is_rejected() {
        let dir = temp_dir("overlap");
        let first = write_segment(&dir, "c1.log", b"AAAA");
        let store = PosixTieredStore::new(dir.join("tiered")).unwrap();
        let mut manager = TieredManager::new(store);
        manager.offload("c1", &first, 0, 10).unwrap();
        let err = manager.offload("c2", &first, 5, 15).unwrap_err();
        assert!(matches!(err, IndexError::Overlap { .. }));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn index_snapshot_reload_preserves_reads() {
        let dir = temp_dir("snapshot");
        let segment = write_segment(&dir, "c1.log", b"hello");
        let tiered_root = dir.join("tiered");
        let store = PosixTieredStore::new(&tiered_root).unwrap();
        let mut manager = TieredManager::new(store);
        manager.offload("c1", &segment, 100, 105).unwrap();
        let snapshot = dir.join("index.json");
        manager.save_index(&snapshot).unwrap();
        assert_eq!(manager.index().lookup(100).unwrap().segment, "c1");

        let index = TieredIndex::load(&snapshot).unwrap();
        let store = PosixTieredStore::new(&tiered_root).unwrap();
        let manager = TieredManager::with_index(store, index);
        assert_eq!(manager.read(102, 3).unwrap(), b"llo");
        assert!(manager.store().contains("c1"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
