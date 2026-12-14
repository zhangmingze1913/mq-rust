//! Optional RocksDB timer timeline (2.1 foundation for E_T=R).
//! 可选的 RocksDB 定时时间线（E_T=R 的 2.1 基础）。

use rocksdb::{IteratorMode, DB};

/// RocksDB-backed timeline keyed by (deliver_at_ms, id).
/// 以 (投递时间, id) 为键的 RocksDB 时间线。
pub struct RocksTimeline {
    db: DB,
}

impl RocksTimeline {
    pub fn open(path: &std::path::Path) -> Result<Self, String> {
        let db = DB::open_default(path).map_err(|err| err.to_string())?;
        Ok(Self { db })
    }

    fn key(deliver_at_ms: i64, id: u64) -> [u8; 16] {
        let mut key = [0u8; 16];
        key[0..8].copy_from_slice(&(deliver_at_ms as u64).to_be_bytes());
        key[8..16].copy_from_slice(&id.to_be_bytes());
        key
    }

    pub fn insert(&self, id: u64, deliver_at_ms: i64) -> Result<(), String> {
        self.db
            .put(Self::key(deliver_at_ms, id), id.to_be_bytes())
            .map_err(|err| err.to_string())
    }

    pub fn remove(&self, id: u64, deliver_at_ms: i64) -> Result<(), String> {
        self.db
            .delete(Self::key(deliver_at_ms, id))
            .map_err(|err| err.to_string())
    }

    /// Pop every id due at or before `now_ms`, in delivery order.
    /// 取出 `now_ms` 之前到期的 id，按投递时间顺序。
    pub fn advance(&self, now_ms: i64) -> Result<Vec<u64>, String> {
        let mut due = Vec::new();
        let mut keys = Vec::new();
        for item in self.db.iterator(IteratorMode::Start) {
            let (key, value) = item.map_err(|err| err.to_string())?;
            if key.len() != 16 || value.len() != 8 {
                continue;
            }
            let deliver_at = u64::from_be_bytes(key[0..8].try_into().unwrap()) as i64;
            if deliver_at > now_ms {
                break;
            }
            let id = u64::from_be_bytes(value.as_ref().try_into().unwrap());
            due.push(id);
            keys.push(key.to_vec());
        }
        for key in keys {
            self.db.delete(key).map_err(|err| err.to_string())?;
        }
        Ok(due)
    }

    pub fn len(&self) -> usize {
        self.db.iterator(IteratorMode::Start).count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::RocksTimeline;

    #[test]
    fn pops_due_ids_in_order() {
        let dir = std::env::temp_dir().join(format!(
            "mq-rust-rocks-timeline-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let timeline = RocksTimeline::open(&dir).unwrap();
        timeline.insert(3, 300).unwrap();
        timeline.insert(1, 100).unwrap();
        timeline.insert(2, 200).unwrap();
        assert_eq!(timeline.len(), 3);
        assert_eq!(timeline.advance(150).unwrap(), vec![1]);
        assert_eq!(timeline.advance(300).unwrap(), vec![2, 3]);
        assert!(timeline.is_empty());
        drop(timeline);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
