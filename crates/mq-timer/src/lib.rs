//! Timing wheel foundation for RocketMQ 5.x timer messages.
//! RocketMQ 5.x 定时消息的时间轮基础模块。
//!
//! 5.x replaces the fixed delay-level table with a timer wheel persisted through a
//! TimerLog. This crate provides the in-memory wheel: messages are bucketed by
//! `deliver_at_ms`, and `advance(now_ms)` returns every id whose delivery time has
//! arrived. Durability (TimerLog) and broker integration land in later steps.
//! 5.x 用时间轮 + TimerLog 取代固定延迟级别表。本 crate 提供内存时间轮：按
//! `deliver_at_ms` 分桶，`advance(now_ms)` 返回所有到期 id；持久化（TimerLog）与
//! broker 接入在后续步骤完成。

pub mod log;
#[cfg(feature = "rocksdb")]
pub mod rocks_timeline;

use std::collections::HashMap;

/// One scheduled message.
/// 一条定时消息。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    id: u64,
    deliver_at_ms: i64,
}

/// In-memory timing wheel.
/// 内存时间轮。
pub struct TimerWheel {
    tick_ms: u64,
    buckets: Vec<Vec<Entry>>,
    /// id -> bucket index, so remove/duplicate-insert does not scan every bucket.
    /// id -> 桶下标，使删除/重复插入无需扫描全部桶。
    index: HashMap<u64, usize>,
    len: usize,
}

impl TimerWheel {
    /// Create a wheel with `slots` buckets of `tick_ms` milliseconds each.
    /// 创建包含 `slots` 个桶、每桶 `tick_ms` 毫秒的时间轮。
    pub fn new(tick_ms: u64, slots: usize) -> Self {
        assert!(tick_ms > 0, "tick_ms must be > 0");
        assert!(slots > 0, "slots must be > 0");
        Self {
            tick_ms,
            buckets: vec![Vec::new(); slots],
            index: HashMap::new(),
            len: 0,
        }
    }

    fn bucket_of(&self, deliver_at_ms: i64) -> usize {
        let ticks = deliver_at_ms.max(0) as u64 / self.tick_ms;
        (ticks % self.buckets.len() as u64) as usize
    }

    /// Schedule `id` for `deliver_at_ms`; a previous schedule for the same id is
    /// replaced. Past timestamps are returned by the next `advance`.
    /// 将 `id` 安排在 `deliver_at_ms`；同一 id 的旧安排会被替换。过去时间会在下一次
    /// `advance` 返回。
    pub fn insert(&mut self, id: u64, deliver_at_ms: i64) {
        self.remove(id);
        let bucket = self.bucket_of(deliver_at_ms);
        self.buckets[bucket].push(Entry { id, deliver_at_ms });
        self.index.insert(id, bucket);
        self.len += 1;
    }

    /// Cancel a scheduled id, returning whether it existed.
    /// 取消已安排的 id，返回是否存在。
    pub fn remove(&mut self, id: u64) -> bool {
        let Some(bucket) = self.index.remove(&id) else {
            return false;
        };
        let before = self.buckets[bucket].len();
        self.buckets[bucket].retain(|entry| entry.id != id);
        let removed = self.buckets[bucket].len() != before;
        if removed {
            self.len -= 1;
        }
        removed
    }

    /// Return ids due at `now_ms`, ordered by delivery time then id.
    /// 返回 `now_ms` 已到期的 id，按投递时间、再按 id 排序。
    pub fn advance(&mut self, now_ms: i64) -> Vec<u64> {
        let mut due: Vec<Entry> = Vec::new();
        for bucket in &mut self.buckets {
            bucket.retain(|entry| {
                if entry.deliver_at_ms <= now_ms {
                    due.push(*entry);
                    false
                } else {
                    true
                }
            });
        }
        for entry in &due {
            self.index.remove(&entry.id);
        }
        self.len -= due.len();
        due.sort_by_key(|entry| (entry.deliver_at_ms, entry.id));
        due.into_iter().map(|entry| entry.id).collect()
    }

    /// Number of scheduled messages.
    /// 已安排消息数。
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Earliest scheduled delivery time, if any.
    /// 最早的投递时间（如有）。
    pub fn next_deadline_ms(&self) -> Option<i64> {
        self.buckets
            .iter()
            .flatten()
            .map(|entry| entry.deliver_at_ms)
            .min()
    }
}

#[cfg(test)]
mod tests {
    use super::TimerWheel;

    #[test]
    fn due_entries_are_returned_in_order() {
        let mut wheel = TimerWheel::new(1_000, 60);
        wheel.insert(3, 5_000);
        wheel.insert(1, 1_000);
        wheel.insert(2, 3_000);
        assert_eq!(wheel.len(), 3);
        assert_eq!(wheel.next_deadline_ms(), Some(1_000));
        assert!(wheel.advance(999).is_empty());
        assert_eq!(wheel.advance(3_000), vec![1, 2]);
        assert_eq!(wheel.len(), 1);
        assert_eq!(wheel.advance(10_000), vec![3]);
        assert!(wheel.is_empty());
    }

    #[test]
    fn duplicate_insert_and_remove() {
        let mut wheel = TimerWheel::new(100, 10);
        wheel.insert(7, 1_000);
        wheel.insert(7, 2_000);
        assert_eq!(wheel.len(), 1);
        assert_eq!(wheel.next_deadline_ms(), Some(2_000));
        assert!(wheel.remove(7));
        assert!(!wheel.remove(7));
        assert!(wheel.advance(10_000).is_empty());
    }

    #[test]
    fn past_and_wrapped_deadlines_fire() {
        let mut wheel = TimerWheel::new(10, 4);
        wheel.insert(1, -5);
        wheel.insert(2, 1_000);
        assert_eq!(wheel.advance(0), vec![1]);
        assert_eq!(wheel.advance(1_000), vec![2]);
    }
}
