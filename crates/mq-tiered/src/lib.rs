//! Tiered-storage provider foundation for RocketMQ 5.x.
//! RocketMQ 5.x 分层存储 provider 基础模块。
//!
//! 5.x offloads cold CommitLog segments to a tiered store (POSIX/S3) and keeps a
//! local index/cache. This crate defines the provider boundary and a POSIX
//! implementation with atomic writes; the broker-side offload policy, index and
//! read cache arrive in later steps.
//! 5.x 将冷 CommitLog 段下沉到分层存储（POSIX/S3），本地保留索引/缓存。本 crate
//! 定义 provider 边界并提供原子写入的 POSIX 实现；broker 侧下沉策略、索引与读缓存
//! 在后续步骤完成。

pub mod index;
pub mod manager;

use std::io;
use std::path::{Path, PathBuf};

/// A tiered-storage provider keyed by segment name.
/// 以段名为 key 的分层存储 provider。
pub trait TieredStore: Send + Sync {
    /// Store (or replace) one segment.
    /// 写入（或替换）一个段。
    fn put(&self, key: &str, data: &[u8]) -> io::Result<()>;

    /// Read one segment; `NotFound` when absent.
    /// 读取一个段；不存在时返回 `NotFound`。
    fn get(&self, key: &str) -> io::Result<Vec<u8>>;

    /// Delete one segment; missing keys are not an error.
    /// 删除一个段；key 不存在不视为错误。
    fn delete(&self, key: &str) -> io::Result<()>;

    /// True when the segment exists.
    /// 段是否存在。
    fn contains(&self, key: &str) -> bool;
}

/// POSIX directory provider: one file per segment, written via a temp file and
/// rename so readers never observe a partial segment.
/// POSIX 目录 provider：每段一个文件，先写临时文件再 rename，避免读到半段。
pub struct PosixTieredStore {
    root: PathBuf,
}

impl PosixTieredStore {
    /// Create a provider rooted at `root` (created on demand).
    /// 创建以 `root` 为根目录的 provider（按需创建目录）。
    pub fn new(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn path_for(&self, key: &str) -> io::Result<PathBuf> {
        if key.is_empty() || key.contains('/') || key.contains('\\') || key == "." || key == ".." {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid tiered segment key: {key}"),
            ));
        }
        Ok(self.root.join(key))
    }
}

impl TieredStore for PosixTieredStore {
    fn put(&self, key: &str, data: &[u8]) -> io::Result<()> {
        let path = self.path_for(key)?;
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, data)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    fn get(&self, key: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.path_for(key)?)
    }

    fn delete(&self, key: &str) -> io::Result<()> {
        match std::fs::remove_file(self.path_for(key)?) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err),
        }
    }

    fn contains(&self, key: &str) -> bool {
        self.path_for(key).is_ok_and(|path| path.exists())
    }
}

#[cfg(test)]
mod tests {
    use super::{PosixTieredStore, TieredStore};
    use std::io;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "mq-tiered-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn put_get_overwrite_and_delete() {
        let dir = temp_dir("crud");
        let store = PosixTieredStore::new(&dir).unwrap();
        assert!(!store.contains("segment-1"));
        store.put("segment-1", b"first").unwrap();
        assert!(store.contains("segment-1"));
        assert_eq!(store.get("segment-1").unwrap(), b"first");
        store.put("segment-1", b"second").unwrap();
        assert_eq!(store.get("segment-1").unwrap(), b"second");
        store.delete("segment-1").unwrap();
        assert!(!store.contains("segment-1"));
        // Deleting a missing segment is idempotent.
        store.delete("segment-1").unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn missing_segment_is_not_found() {
        let dir = temp_dir("missing");
        let store = PosixTieredStore::new(&dir).unwrap();
        let err = store.get("absent").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_path_traversal_keys() {
        let dir = temp_dir("traversal");
        let store = PosixTieredStore::new(&dir).unwrap();
        for key in ["", "..", ".", "a/b", "a\\b"] {
            let err = store.put(key, b"x").unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "key={key:?}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
