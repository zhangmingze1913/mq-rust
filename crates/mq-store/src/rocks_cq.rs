//! Optional RocksDB-backed ConsumeQueue index (2.1 foundation).
//! 可选的 RocksDB ConsumeQueue 索引（2.1 基础）。

use crate::{MqError, Result};
use rocksdb::{IteratorMode, DB};

/// RocksDB-backed CQ: owner maps `offset -> 20-byte CQ entry`.
/// RocksDB CQ：以 offset 为 key 保存 20 字节 CQ 条目。
pub struct RocksCq {
    db: DB,
}

impl RocksCq {
    /// Open (or create) a RocksDB CQ at `path`.
    pub fn open(path: &std::path::Path) -> Result<Self> {
        let db = DB::open_default(path).map_err(|err| MqError::Store(err.to_string()))?;
        Ok(Self { db })
    }

    pub fn put(&self, offset: u64, entry: &[u8]) -> Result<()> {
        self.db
            .put(offset.to_be_bytes(), entry)
            .map_err(|err| MqError::Store(err.to_string()))
    }

    pub fn get(&self, offset: u64) -> Result<Option<Vec<u8>>> {
        self.db
            .get(offset.to_be_bytes())
            .map_err(|err| MqError::Store(err.to_string()))
    }

    pub fn delete(&self, offset: u64) -> Result<()> {
        self.db
            .delete(offset.to_be_bytes())
            .map_err(|err| MqError::Store(err.to_string()))
    }

    /// All entries in offset order.
    pub fn entries(&self) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut out = Vec::new();
        for item in self.db.iterator(IteratorMode::Start) {
            let (key, value) = item.map_err(|err| MqError::Store(err.to_string()))?;
            if key.len() != 8 {
                continue;
            }
            let offset = u64::from_be_bytes(key.as_ref().try_into().unwrap());
            out.push((offset, value.to_vec()));
        }
        Ok(out)
    }

    pub fn flush(&self) -> Result<()> {
        self.db
            .flush()
            .map_err(|err| MqError::Store(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::RocksCq;

    #[test]
    fn stores_and_scans_entries() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-rocks-cq-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cq = RocksCq::open(&dir).unwrap();
        cq.put(2, &[2u8; 20]).unwrap();
        cq.put(1, &[1u8; 20]).unwrap();
        cq.flush().unwrap();
        assert_eq!(cq.get(1).unwrap().unwrap(), vec![1u8; 20]);
        let entries = cq.entries().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 1);
        assert_eq!(entries[1].0, 2);
        cq.delete(1).unwrap();
        assert!(cq.get(1).unwrap().is_none());
        drop(cq);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
