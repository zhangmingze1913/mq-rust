//! Combined consume queue for LiteTopic/LMQ.
//! LiteTopic/LMQ 的合并消费队列。
//!
//! A lite consumer group may subscribe to many lite topics. 5.x merges their
//! message references into one combined consume queue so a single pull sees
//! interleaved records while each lite queue keeps its own offset. This module is
//! the in-memory model of that mapping; the broker-side store backing lands later.
//! lite 消费组可订阅多个 lite topic。5.x 将它们的消息引用合并进一个合并消费队列，
//! 一次拉取即可看到交错记录，同时每个 lite 队列保留自己的位点。本模块是该映射的
//! 内存模型；broker 侧存储支撑在后续步骤完成。

use std::collections::VecDeque;

/// One reference in the combined queue.
/// 合并队列中的一条引用。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CombinedRecord {
    /// Combined offset (position in this queue).
    /// 合并位点（本队列中的位置）。
    pub offset: i64,
    /// Lite topic that owns the message.
    /// 消息所属的 lite topic。
    pub lite_topic: String,
    /// Offset inside the lite topic's own queue.
    /// 在 lite topic 自身队列中的位点。
    pub lite_offset: i64,
}

/// In-memory combined consume queue.
/// 内存合并消费队列。
pub struct CombineConsumeQueue {
    base: i64,
    entries: VecDeque<(String, i64)>,
}

impl Default for CombineConsumeQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl CombineConsumeQueue {
    pub fn new() -> Self {
        Self {
            base: 0,
            entries: VecDeque::new(),
        }
    }

    /// Append a lite record and return its combined offset.
    /// 追加一条 lite 记录并返回其合并位点。
    pub fn append(&mut self, lite_topic: &str, lite_offset: i64) -> i64 {
        let offset = self.base + self.entries.len() as i64;
        self.entries
            .push_back((lite_topic.to_string(), lite_offset));
        offset
    }

    /// Read up to `max` records starting at `offset`.
    /// 从 `offset` 起读取至多 `max` 条记录。
    pub fn read(&self, offset: i64, max: usize) -> Vec<CombinedRecord> {
        if max == 0 || offset < self.base {
            return Vec::new();
        }
        let start = (offset - self.base) as usize;
        self.entries
            .iter()
            .enumerate()
            .skip(start)
            .take(max)
            .map(|(index, (lite_topic, lite_offset))| CombinedRecord {
                offset: self.base + index as i64,
                lite_topic: lite_topic.clone(),
                lite_offset: *lite_offset,
            })
            .collect()
    }

    /// Drop every record with `offset <= acked`, advancing the base.
    /// 删除 `offset <= acked` 的记录并推进基准位点。
    pub fn ack(&mut self, acked: i64) -> usize {
        let remove = ((acked - self.base + 1).clamp(0, self.entries.len() as i64)) as usize;
        for _ in 0..remove {
            self.entries.pop_front();
        }
        self.base += remove as i64;
        remove
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// First available combined offset.
    /// 当前最小可用合并位点。
    pub fn base_offset(&self) -> i64 {
        self.base
    }

    /// Next combined offset an append would use.
    /// 下一次追加将使用的合并位点。
    pub fn next_offset(&self) -> i64 {
        self.base + self.entries.len() as i64
    }
}

#[cfg(test)]
mod tests {
    use super::CombineConsumeQueue;

    #[test]
    fn append_and_read_keep_lite_offsets() {
        let mut queue = CombineConsumeQueue::new();
        assert_eq!(queue.append("a", 0), 0);
        assert_eq!(queue.append("b", 5), 1);
        assert_eq!(queue.append("a", 1), 2);
        assert_eq!(queue.next_offset(), 3);
        let records = queue.read(0, 10);
        assert_eq!(records.len(), 3);
        assert_eq!(records[1].lite_topic, "b");
        assert_eq!(records[1].lite_offset, 5);
        assert_eq!(queue.read(1, 1)[0].offset, 1);
        assert!(queue.read(9, 1).is_empty());
    }

    #[test]
    fn ack_advances_base_and_guards_old_reads() {
        let mut queue = CombineConsumeQueue::new();
        for index in 0..5 {
            queue.append("t", index);
        }
        assert_eq!(queue.ack(2), 3);
        assert_eq!(queue.base_offset(), 3);
        assert_eq!(queue.len(), 2);
        assert!(queue.read(0, 10).is_empty());
        let records = queue.read(3, 10);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].lite_offset, 3);
        assert_eq!(queue.ack(99), 2);
        assert_eq!(queue.next_offset(), 5);
        assert!(queue.is_empty());
    }

    #[test]
    fn ack_before_base_is_a_noop() {
        let mut queue = CombineConsumeQueue::new();
        queue.append("t", 0);
        assert_eq!(queue.ack(-1), 0);
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.base_offset(), 0);
    }
}
