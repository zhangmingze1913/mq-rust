//! Append-only TimerLog for 5.x timer messages.
//! 5.x 定时消息的追加式 TimerLog。
//!
//! The wheel is rebuilt from this log on startup. Records are fixed 25 bytes
//! (`len:u32`, `op:u8`, `id:u64`, `deliver_at_ms:i64`, `checksum:u32`); a torn
//! trailing record is ignored and truncated so a crash does not poison recovery.
//! 启动时由本日志重建时间轮。记录固定 25 字节（`len`、`op`、`id`、投递时间、校验和）；
//! 尾部的半条记录会被忽略并截断，避免崩溃损坏后续恢复。

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::TimerWheel;

const RECORD_LEN: usize = 25;
const PAYLOAD_LEN: u32 = 17;
const OP_INSERT: u8 = 1;
const OP_DELETE: u8 = 2;

/// One durable timer operation.
/// 一条持久化定时操作。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimerLogOp {
    Insert { id: u64, deliver_at_ms: i64 },
    Delete { id: u64 },
}

/// Append-only timer log.
/// 追加式定时日志。
pub struct TimerLog {
    file: File,
    path: PathBuf,
    records: u64,
}

impl TimerLog {
    /// Open (or create) the log, repairing a torn tail, and position at the end.
    /// 打开/创建日志、修复损坏尾部并定位到末尾。
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Read+append without truncate: set_len in replay is allowed on this handle.
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&path)?;
        file.seek(SeekFrom::End(0))?;
        let mut log = Self {
            file,
            path,
            records: 0,
        };
        log.replay()?;
        Ok(log)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> u64 {
        self.records
    }

    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    /// Durably append one operation.
    /// 追加一条操作并落盘。
    pub fn append(&mut self, op: TimerLogOp) -> io::Result<()> {
        let record = encode(op);
        self.file.write_all(&record)?;
        self.file.sync_data()?;
        self.records += 1;
        Ok(())
    }

    /// Replay every valid record, truncating a torn tail.
    /// 重放全部有效记录，并截断损坏的尾部。
    pub fn replay(&mut self) -> io::Result<Vec<TimerLogOp>> {
        self.file.seek(SeekFrom::Start(0))?;
        let mut data = Vec::new();
        self.file.read_to_end(&mut data)?;
        let mut ops = Vec::new();
        let mut offset = 0usize;
        while offset + RECORD_LEN <= data.len() {
            match decode(&data[offset..offset + RECORD_LEN]) {
                Some(op) => {
                    ops.push(op);
                    offset += RECORD_LEN;
                }
                None => break,
            }
        }
        if offset != data.len() {
            self.file.set_len(offset as u64)?;
            self.file.sync_data()?;
        }
        self.file.seek(SeekFrom::End(0))?;
        self.records = ops.len() as u64;
        Ok(ops)
    }

    /// Rebuild `wheel` from the log and return the number of applied operations.
    /// 由日志重建 `wheel`，返回应用的操作数。
    pub fn recover_into(&mut self, wheel: &mut TimerWheel) -> io::Result<usize> {
        let ops = self.replay()?;
        for op in &ops {
            match *op {
                TimerLogOp::Insert { id, deliver_at_ms } => wheel.insert(id, deliver_at_ms),
                TimerLogOp::Delete { id } => {
                    wheel.remove(id);
                }
            }
        }
        Ok(ops.len())
    }
}

fn encode(op: TimerLogOp) -> [u8; RECORD_LEN] {
    let mut payload = [0u8; PAYLOAD_LEN as usize];
    match op {
        TimerLogOp::Insert { id, deliver_at_ms } => {
            payload[0] = OP_INSERT;
            payload[1..9].copy_from_slice(&id.to_le_bytes());
            payload[9..17].copy_from_slice(&deliver_at_ms.to_le_bytes());
        }
        TimerLogOp::Delete { id } => {
            payload[0] = OP_DELETE;
            payload[1..9].copy_from_slice(&id.to_le_bytes());
        }
    }
    let mut record = [0u8; RECORD_LEN];
    record[0..4].copy_from_slice(&PAYLOAD_LEN.to_le_bytes());
    record[4..21].copy_from_slice(&payload);
    record[21..25].copy_from_slice(&checksum(&payload).to_le_bytes());
    record
}

fn decode(record: &[u8]) -> Option<TimerLogOp> {
    let len = u32::from_le_bytes(record[0..4].try_into().ok()?);
    if len != PAYLOAD_LEN {
        return None;
    }
    let payload = &record[4..21];
    let expected = u32::from_le_bytes(record[21..25].try_into().ok()?);
    if checksum(payload) != expected {
        return None;
    }
    let id = u64::from_le_bytes(payload[1..9].try_into().ok()?);
    match payload[0] {
        OP_INSERT => {
            let deliver_at_ms = i64::from_le_bytes(payload[9..17].try_into().ok()?);
            Some(TimerLogOp::Insert { id, deliver_at_ms })
        }
        OP_DELETE => Some(TimerLogOp::Delete { id }),
        _ => None,
    }
}

fn checksum(payload: &[u8]) -> u32 {
    payload.iter().fold(0u32, |acc, byte| {
        acc.wrapping_mul(31).wrapping_add(u32::from(*byte))
    })
}

impl std::fmt::Debug for TimerLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TimerLog")
            .field("path", &self.path)
            .field("records", &self.records)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::{encode, TimerLog, TimerLogOp};
    use crate::TimerWheel;

    fn temp_path(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "mq-timer-{tag}-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn append_replay_and_recover_into_wheel() {
        let path = temp_path("recover");
        {
            let mut log = TimerLog::open(&path).unwrap();
            log.append(TimerLogOp::Insert {
                id: 1,
                deliver_at_ms: 1_000,
            })
            .unwrap();
            log.append(TimerLogOp::Insert {
                id: 2,
                deliver_at_ms: 2_000,
            })
            .unwrap();
            log.append(TimerLogOp::Delete { id: 1 }).unwrap();
            assert_eq!(log.len(), 3);
        }
        let mut log = TimerLog::open(&path).unwrap();
        assert_eq!(log.len(), 3);
        let mut wheel = TimerWheel::new(100, 60);
        assert_eq!(log.recover_into(&mut wheel).unwrap(), 3);
        assert_eq!(wheel.len(), 1);
        assert_eq!(wheel.next_deadline_ms(), Some(2_000));
        assert_eq!(wheel.advance(2_000), vec![2]);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn torn_tail_is_truncated() {
        let path = temp_path("torn");
        let valid = encode(TimerLogOp::Insert {
            id: 9,
            deliver_at_ms: 500,
        });
        {
            let mut file = std::fs::File::create(&path).unwrap();
            file.write_all(&valid).unwrap();
            file.write_all(&[0u8; 10]).unwrap();
            file.sync_all().unwrap();
        }
        let mut log = TimerLog::open(&path).unwrap();
        assert_eq!(log.len(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 25);
        log.append(TimerLogOp::Insert {
            id: 10,
            deliver_at_ms: 600,
        })
        .unwrap();
        assert_eq!(log.replay().unwrap().len(), 2);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn reopen_keeps_appending() {
        let path = temp_path("append");
        {
            let mut log = TimerLog::open(&path).unwrap();
            log.append(TimerLogOp::Insert {
                id: 1,
                deliver_at_ms: 1,
            })
            .unwrap();
        }
        {
            let mut log = TimerLog::open(&path).unwrap();
            log.append(TimerLogOp::Insert {
                id: 2,
                deliver_at_ms: 2,
            })
            .unwrap();
        }
        let mut log = TimerLog::open(&path).unwrap();
        assert_eq!(log.len(), 2);
        assert_eq!(
            log.replay().unwrap(),
            vec![
                TimerLogOp::Insert {
                    id: 1,
                    deliver_at_ms: 1
                },
                TimerLogOp::Insert {
                    id: 2,
                    deliver_at_ms: 2
                }
            ]
        );
        let _ = std::fs::remove_file(path);
    }
}
