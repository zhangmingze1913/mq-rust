//! Read and lookup paths: CQ-backed reads, id/physical lookups and queries.

use super::*;

impl BrokerStore {
    pub(super) fn ensure_lazy_id_index(&self) {
        if !self.lazy || !self.message_indexes.by_id.is_empty() {
            return;
        }
        // Decode the commitlog once to map physical offset -> msg id, then walk
        // the CQ to turn each entry's physical offset into a queue offset. CQ
        // entries are the source of truth after retention trimming.
        let mut by_physical: std::collections::HashMap<u64, (String, i64, i64)> =
            std::collections::HashMap::new();
        for shard_id in 0..self.logs.len() {
            let path = self.root.join(format!("commitlog-{shard_id}"));
            let Ok(mut log) = CommitLog::open_dir(path, 128 * 1024 * 1024) else {
                continue;
            };
            let _ = log.scan_each(|payload| {
                if let Ok((msg, _)) = StoredMessage::decode(payload) {
                    by_physical.insert(
                        msg.physical_offset as u64,
                        (
                            msg.msg_id.clone(),
                            msg.store_timestamp,
                            msg.body.len() as i64,
                        ),
                    );
                }
            });
        }
        let index = &self.message_indexes.by_id;
        for name in self.topic_names() {
            let Some(topic_lock) = self.topics.read().unwrap().get(&name).cloned() else {
                continue;
            };
            let topic = topic_lock.read().unwrap();
            for (queue_id, queue) in topic.queues.iter().enumerate() {
                let queue = queue.read().unwrap();
                let Some(path) = self.cq_path(&name, queue_id as i32) else {
                    continue;
                };
                let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
                let Ok(mut cq) = ConsumeQueue::open_with_segment_naming(
                    &path,
                    segment,
                    self.cq_byte_offset_names,
                ) else {
                    continue;
                };
                let total = cq.len() as usize;
                let mut read = 0usize;
                while read < total {
                    let Ok(entries) = cq.read(read as u64, 1000) else {
                        break;
                    };
                    if entries.is_empty() {
                        break;
                    }
                    for entry in &entries {
                        if let Some((msg_id, timestamp, body_len)) =
                            by_physical.get(&(entry.commitlog_offset.max(0) as u64))
                        {
                            let position = queue.base_offset + read as i64;
                            index.insert(msg_id.clone(), (name.clone(), queue_id as i32, position));
                            self.time_index
                                .write()
                                .entry((name.clone(), queue_id as i32))
                                .or_default()
                                .push((position, *timestamp, *body_len));
                        }
                        read += 1;
                    }
                }
            }
        }
        tracing::info!(entries = index.len(), "lazy id index built on demand");
    }

    pub fn message_by_id(&self, msg_id: &str) -> Option<StoredMessage> {
        self.ensure_lazy_id_index();
        let started = Instant::now();
        let (topic, queue_id, queue_offset) =
            self.message_indexes.by_id.get(msg_id)?;
        if self.lazy {
            let (messages, _, _) = self.read(&topic, queue_id, queue_offset, 1).ok()?;
            return messages.into_iter().next();
        }
        record_msg_index_query(started.elapsed().as_micros() as u64);
        let topic = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic = topic.read().unwrap();
        let queue = topic.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)
            .cloned()
    }

    pub fn message_meta_by_id(&self, msg_id: &str) -> Option<MessageMeta> {
        let (topic, queue_id, queue_offset) =
            self.message_indexes.by_id.get(msg_id)?;
        let topic_lock = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic_lock = topic_lock.read().unwrap();
        let queue = topic_lock.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        let message = queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)?;
        Some(MessageMeta {
            msg_id: message.msg_id.clone(),
            topic: message.topic.clone(),
            queue_id: message.queue_id,
            queue_offset: message.queue_offset,
            physical_offset: message.physical_offset,
        })
    }

    pub fn index_last_update(&self) -> (i64, i64) {
        self.wait_index_file_pending();
        self.index_file
            .as_ref()
            .map(|index| index.lock().last_update())
            .unwrap_or((0, 0))
    }

    pub fn query_by_key(&self, topic: &str, key: &str, max: usize) -> Result<Vec<StoredMessage>> {
        if self.lazy {
            return self.lazy_scan_messages(Some(topic), max, |msg| {
                Self::stored_properties(&msg.properties)
                    .iter()
                    .any(|(name, value)| {
                        name == "KEYS" && value.split([' ', ',']).any(|item| item == key)
                    })
            });
        }
        self.wait_index_file_pending();
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().get(&format!("{topic}#{key}"), max)?;
            record_index_query(started.elapsed().as_micros() as u64);
            hits
        };
        let mut out = Vec::new();
        for hit in hits {
            let Some(msg) = self.message_by_physical(hit.phy_offset) else {
                continue;
            };
            if msg.topic == topic && index_keys(&msg).iter().any(|candidate| candidate == key) {
                out.push(msg);
            }
        }
        Ok(out)
    }

    pub fn query_by_time(
        &self,
        from_ms: i64,
        to_ms: i64,
        max: usize,
    ) -> Result<Vec<StoredMessage>> {
        if self.lazy {
            return self.lazy_scan_messages(None, max, |msg| {
                msg.store_timestamp >= from_ms && msg.store_timestamp <= to_ms
            });
        }
        self.wait_index_file_pending();
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().query_by_time(from_ms, to_ms, max)?;
            record_index_query(started.elapsed().as_micros() as u64);
            hits
        };
        Ok(hits
            .into_iter()
            .filter_map(|hit| self.message_by_physical(hit.phy_offset))
            .collect())
    }

    pub(super) fn stored_properties(properties: &str) -> Vec<(String, String)> {
        properties
            .split('\u{2}')
            .filter(|pair| !pair.is_empty())
            .filter_map(|pair| {
                pair.split_once('\u{1}')
                    .map(|(key, value)| (key.to_string(), value.to_string()))
            })
            .collect()
    }

    /// Lazy startup skips the id/time index, so queries scan the CQ entries on
    /// demand instead of consulting an index that was never built.
    pub(super) fn lazy_scan_messages<F>(
        &self,
        topic: Option<&str>,
        max: usize,
        mut keep: F,
    ) -> Result<Vec<StoredMessage>>
    where
        F: FnMut(&StoredMessage) -> bool,
    {
        let names = match topic {
            Some(name) => vec![name.to_string()],
            None => self.topic_names(),
        };
        let mut out = Vec::new();
        for name in names {
            let queues = self
                .topics
                .read()
                .unwrap()
                .get(&name)
                .cloned()
                .map(|topic| topic.read().unwrap().queues.len() as i32)
                .unwrap_or(0);
            for queue in 0..queues {
                let end = self.max_offset(&name, queue);
                let mut offset = 0i64;
                while offset < end && out.len() < max {
                    let (messages, next, _) = self.read(&name, queue, offset, 64)?;
                    if messages.is_empty() {
                        break;
                    }
                    for message in messages {
                        if keep(&message) {
                            out.push(message);
                            if out.len() >= max {
                                return Ok(out);
                            }
                        }
                    }
                    if next <= offset {
                        offset += 64;
                    } else {
                        offset = next;
                    }
                }
            }
        }
        Ok(out)
    }

    pub(super) fn message_by_physical(&self, physical_offset: i64) -> Option<StoredMessage> {
        if !self.lazy
            && !self.message_indexes.by_physical.contains_key(&physical_offset)
        {
            // Single SEND appends skip the by_physical map to keep the hot path
            // small; resolve rare physical-offset lookups from the in-memory
            // queue view.
            let mut found = None;
            for name in self.topic_names() {
                let Some(topic_lock) = self.topics.read().unwrap().get(&name).cloned() else {
                    continue;
                };
                let topic = topic_lock.read().unwrap();
                for queue_lock in &topic.queues {
                    let queue = queue_lock.read().unwrap();
                    for msg in &queue.messages {
                        if msg.physical_offset == physical_offset {
                            found = Some(msg.clone());
                        }
                    }
                }
            }
            if found.is_some() {
                return found;
            }
            // Fall through to the CQ scan when the in-memory view does not
            // contain the message (e.g. lazy/unloaded state).
        }
        if self.lazy
            || !self.message_indexes.by_physical.contains_key(&physical_offset)
        {
            // No physical index in lazy mode: scan the CQ tables for the entry
            // that points at this commitlog offset, then read it on demand.
            let target = physical_offset.max(0) as u64;
            for name in self.topic_names() {
                let Some(topic_lock) = self.topics.read().unwrap().get(&name).cloned() else {
                    continue;
                };
                let topic = topic_lock.read().unwrap();
                for (queue_id, queue_lock) in topic.queues.iter().enumerate() {
                    let Some(path) = self.cq_path(&name, queue_id as i32) else {
                        continue;
                    };
                    let segment = self.cq_segment_entries.load(Ordering::Relaxed).max(1);
                    let Ok(mut cq) = ConsumeQueue::open_with_segment_naming(
                        &path,
                        segment,
                        self.cq_byte_offset_names,
                    ) else {
                        continue;
                    };
                    let total = cq.len() as usize;
                    let base = queue_lock.read().unwrap().base_offset;
                    let mut read = 0usize;
                    while read < total {
                        let Ok(entries) = cq.read(read as u64, 1000) else {
                            break;
                        };
                        if entries.is_empty() {
                            break;
                        }
                        for entry in &entries {
                            if entry.commitlog_offset.max(0) as u64 == target {
                                let (messages, _, _) = self
                                    .read(&name, queue_id as i32, base + read as i64, 1)
                                    .ok()?;
                                return messages.into_iter().next();
                            }
                            read += 1;
                        }
                    }
                }
            }
            return None;
        }
        let (topic, queue_id, queue_offset) =
            self.message_indexes.by_physical.get(&physical_offset)?;
        let topic = self.topics.read().unwrap().get(&topic).cloned()?;
        let topic = topic.read().unwrap();
        let queue = topic.queues.get(queue_id as usize)?;
        let queue = queue.read().unwrap();
        queue
            .messages
            .get((queue_offset - queue.base_offset) as usize)
            .cloned()
    }

    pub(super) fn cq_path(&self, topic: &str, queue_id: i32) -> Option<PathBuf> {
        let root = self.cq_root.as_ref()?;
        let topic_dir: std::borrow::Cow<'_, str> = if topic.contains(['/', '\\', ':']) {
            std::borrow::Cow::Owned(topic.replace(['/', '\\', ':'], "_"))
        } else {
            std::borrow::Cow::Borrowed(topic)
        };
        let queue = queue_id.to_string();
        let segment = "00000000000000000000";
        let modern = root.join("cq").join(&*topic_dir).join(&queue).join(segment);
        if modern.exists() {
            return Some(modern);
        }
        // 4.9.8 stores consume queues under `consumequeue/`.
        let legacy = root
            .join("consumequeue")
            .join(&*topic_dir)
            .join(&queue)
            .join(segment);
        if legacy.exists() {
            return Some(legacy);
        }
        Some(modern)
    }
}

impl BrokerStore {
    fn read_from_cq(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max: usize,
    ) -> Option<Result<(Vec<StoredMessage>, i64, i64)>> {
        if max == 0 {
            return None;
        }
        let path = self.cq_path(topic, queue_id)?;
        let mut cq = ConsumeQueue::open_with_segment_naming(
            &path,
            self.cq_segment_entries.load(Ordering::Relaxed),
            self.cq_byte_offset_names,
        )
        .ok()?;
        if cq.is_empty() {
            return None;
        }
        let base = self
            .topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().base_offset)
            })
            .unwrap_or(0);
        // A preallocated RocketMQ segment reports 300k entries from its size;
        // the lazy seed holds the real count. Zero-filled slots end the run.
        let seeded = self
            .topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().len)
            })
            .unwrap_or(cq.len() as i64);
        let len = base + seeded;
        let start = offset.max(base).min(len);
        let mut entries = cq.read((start - base) as u64, max).ok()?;
        entries.retain(|entry| entry.commitlog_offset != 0 || entry.msg_size != 0);
        entries.truncate((len - start).max(0) as usize);
        let mut out = Vec::with_capacity(entries.len());
        // A queue is always appended to the same CommitLog shard.
        let shard = queue_id.rem_euclid(self.shards as i32) as usize;
        let log = self.logs.get(shard)?;
        let mut log = log.lock();
        for (i, entry) in entries.into_iter().enumerate() {
            let physical = entry.commitlog_offset.max(0);
            // Local commitlog first, then the tiered copy if the segment was
            // offloaded/evicted. 先读本地 commitlog，段被下沉/淘汰时回退到分层副本。
            let decoded = match log.read_at(physical as u64) {
                Ok(payload) => StoredMessage::decode(&payload).ok().map(|(msg, _)| msg),
                Err(_) => tiered_message(&self.root, shard, physical as u64),
            };
            let mut msg = decoded?;
            msg.queue_offset = start + i as i64;
            msg.queue_id = queue_id;
            msg.physical_offset = entry.commitlog_offset;
            out.push(msg);
        }
        Some(Ok((out, start, len)))
    }

    pub fn read(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max: usize,
    ) -> Result<(Vec<StoredMessage>, i64, i64)> {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(t) = topic_lock else {
            return Ok((Vec::new(), 0, 0));
        };
        // ConsumeQueue appends are write-behind; flush this queue before
        // read_from_cq opens an independent file handle for the same path.
        if let Some(cq) = self
            .cq
            .read()
            .unwrap()
            .get(topic)
            .and_then(|queues| queues.get(&queue_id))
            .cloned()
        {
            cq.lock().unwrap().flush_pending()?;
        }
        if let Some(result) = self.read_from_cq(topic, queue_id, offset, max) {
            return result;
        }
        let t = t.read().unwrap();
        if queue_id < 0 || queue_id >= t.queues.len() as i32 {
            return Err(MqError::Invalid(format!(
                "queue id {queue_id} out of range for topic {topic}"
            )));
        }
        let queue = t.queues[queue_id as usize].read().unwrap();
        let base = queue.base_offset;
        let len = base + queue.messages.len() as i64;
        let start = offset.max(base).min(len);
        let start_rel = (start - base) as usize;
        let end = (start_rel + max).min(queue.messages.len());
        Ok((queue.messages[start_rel..end].to_vec(), start, len))
    }

    pub fn topic_exists(&self, topic: &str) -> bool {
        self.topics.read().unwrap().contains_key(topic)
    }

    pub fn max_offset(&self, topic: &str, queue_id: i32) -> i64 {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        topic_lock
            .and_then(|t| {
                t.read().unwrap().queues.get(queue_id as usize).map(|q| {
                    let q = q.read().unwrap();
                    q.base_offset + q.len
                })
            })
            .unwrap_or(0)
    }

    pub fn find_by_msg_id(&self, msg_id: &str) -> Option<StoredMessage> {
        if let Some((topic, queue_id, offset)) =
            self.message_indexes.by_id.get(msg_id)
        {
            if let Some(topic) = self.topics.read().unwrap().get(&topic).cloned() {
                let topic = topic.read().unwrap();
                if let Some(queue) = topic.queues.get(queue_id as usize) {
                    let queue = queue.read().unwrap();
                    let rel = offset - queue.base_offset;
                    if rel >= 0 {
                        if let Some(msg) = queue.messages.get(rel as usize) {
                            return Some(msg.clone());
                        }
                    }
                }
            }
        }
        let topics: Vec<_> = self.topics.read().unwrap().values().cloned().collect();
        for topic in topics {
            for queue in &topic.read().unwrap().queues {
                let queue = queue.read().unwrap();
                if let Some(msg) = queue.messages.iter().find(|m| m.msg_id == msg_id) {
                    return Some(msg.clone());
                }
            }
        }
        None
    }

    /// Monotonic retry counter per original message. The Java client always
    /// sends `originMsgId` of the *original* message, so incrementing the
    /// origin's stored `reconsume_times` would loop at 1 forever.
    pub fn next_retry_times(&self, origin_msg_id: &str, base: i32) -> i32 {
        let mut counts = self.retry_counts.write().unwrap();
        let current = counts.get(origin_msg_id).copied().unwrap_or(base);
        let next = current.saturating_add(1);
        counts.insert(origin_msg_id.to_string(), next);
        if let Some(log) = &self.retry_log {
            if let Ok(payload) = serde_json::to_vec(&(origin_msg_id.to_string(), next)) {
                let mut log = log.lock().unwrap();
                let _ = log.append(&payload);
            }
        }
        next
    }

    pub fn min_offset(&self, topic: &str, queue_id: i32) -> i64 {
        self.topics
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .and_then(|t| {
                t.read()
                    .unwrap()
                    .queues
                    .get(queue_id as usize)
                    .map(|q| q.read().unwrap().base_offset)
            })
            .unwrap_or(0)
    }

    /// `MessageStore#getOffsetInQueueByTime`: queue offset of the first message
    /// whose store timestamp is >= `timestamp_ms`. A negative timestamp means
    /// "current max offset"; an empty/unknown queue yields the queue's min
    /// offset; a timestamp past the last message yields the max offset.
    pub fn offset_by_timestamp(&self, topic: &str, queue_id: i32, timestamp_ms: i64) -> i64 {
        if timestamp_ms < 0 {
            return self.max_offset(topic, queue_id);
        }
        let topic_key = topic.to_string();
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(topic_lock) = topic_lock else {
            return 0;
        };
        let topic = topic_lock.read().unwrap();
        let Some(queue_lock) = topic.queues.get(queue_id as usize) else {
            return 0;
        };
        let queue = queue_lock.read().unwrap();
        if self.lazy {
            self.ensure_lazy_id_index();
            let max = queue.base_offset + queue.len;
            if let Some(entries) = self.time_index.read().get(&(topic_key, queue_id)) {
                let index = entries.partition_point(|(_, stored_at, _)| *stored_at < timestamp_ms);
                if let Some((position, _, _)) = entries.get(index) {
                    return *position;
                }
            }
            return max;
        }
        let Some(first) = queue.messages.first() else {
            return queue.base_offset;
        };
        if timestamp_ms <= first.store_timestamp {
            return first.queue_offset;
        }
        for msg in &queue.messages {
            if msg.store_timestamp >= timestamp_ms {
                return msg.queue_offset;
            }
        }
        queue.base_offset + queue.len
    }

    /// `MessageStore#getEarliestMessageTime`: `-1` when the queue has no data.
    pub fn earliest_store_time(&self, topic: &str, queue_id: i32) -> i64 {
        let topic_lock = self.topics.read().unwrap().get(topic).cloned();
        let Some(topic_lock) = topic_lock else {
            return -1;
        };
        let topic = topic_lock.read().unwrap();
        let Some(queue_lock) = topic.queues.get(queue_id as usize) else {
            return -1;
        };
        let queue = queue_lock.read().unwrap();
        queue
            .messages
            .first()
            .map(|msg| msg.store_timestamp)
            .unwrap_or(-1)
    }

    /// `VIEW_MESSAGE_BY_ID` (33): the message stored at a commitlog physical
    /// offset. RocketMQ's admin tool decodes an offset msgId into this offset.
    pub fn find_by_physical(&self, physical_offset: i64) -> Option<StoredMessage> {
        self.message_by_physical(physical_offset)
    }
}

/// Read one message back from the tiered segment that covers `physical`.
/// 从覆盖 `physical` 的分层段中读回一条消息。
fn tiered_message(
    root: &std::path::Path,
    shard: usize,
    physical: u64,
) -> Option<mq_protocol::message::StoredMessage> {
    let tier_root = std::env::var("MQ_TIERED_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| root.join("tiered"));
    if !tier_root.exists() {
        return None;
    }
    let prefix = format!("commitlog-{shard}-");
    for entry in std::fs::read_dir(tier_root).ok()?.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(base) = name.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(base) = base.parse::<u64>() else {
            continue;
        };
        if base > physical {
            continue;
        }
        let bytes = std::fs::read(entry.path()).ok()?;
        mq_store::throttle_cold_read(bytes.len() as u64);
        if let Ok(messages) = mq_store::decode_segment(&bytes) {
            if let Some(message) = messages
                .into_iter()
                .find(|message| message.physical_offset == physical as i64)
            {
                return Some(message);
            }
        }
    }
    None
}
