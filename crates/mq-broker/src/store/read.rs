//! Read and lookup paths: CQ-backed reads, id/physical lookups and queries.

use super::*;

impl BrokerStore {
    pub(super) fn ensure_lazy_id_index(&self) {
        if !self.lazy || !self.message_indexes.read().by_id.is_empty() {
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
        let mut indexes = self.message_indexes.write();
        let index = &mut indexes.by_id;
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
            self.message_indexes.read().by_id.get(msg_id).cloned()?;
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
            self.message_indexes.read().by_id.get(msg_id).cloned()?;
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
        self.index_file
            .as_ref()
            .map(|index| index.lock().unwrap().last_update())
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
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().unwrap().get(&format!("{topic}#{key}"), max)?;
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
        let Some(index) = &self.index_file else {
            return Ok(Vec::new());
        };
        let hits = {
            let started = Instant::now();
            let hits = index.lock().unwrap().query_by_time(from_ms, to_ms, max)?;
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
        if self.lazy {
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
        let (topic, queue_id, queue_offset) = self
            .message_indexes
            .read()
            .by_physical
            .get(&physical_offset)
            .cloned()?;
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
