//! Append and topic-registration paths, including consume-queue writes.
//! 追加与 topic 注册路径，包括 ConsumeQueue 写入。

use super::*;

impl BrokerStore {
    pub fn append(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.append_internal(msg, true)
    }

    /// Persist a batch in one writer job, then register each message.
    pub fn append_batch(&self, msgs: Vec<StoredMessage>) -> Result<Vec<StoredMessage>> {
        if msgs.is_empty() {
            return Ok(Vec::new());
        }
        let started = Instant::now();
        let (persisted, encoded_lens) = if let Some(writer) = &self.writer {
            let (result, lens) = writer.submit_batch(msgs)?;
            if self.sync_flush() {
                writer.sync()?;
            }
            (result, Some(lens))
        } else {
            let shard = msgs[0].queue_id.rem_euclid(self.shards as i32) as usize;
            let mut out = Vec::with_capacity(msgs.len());
            let mut lens = Vec::with_capacity(msgs.len());
            if let Some(log) = self.logs.get(shard) {
                let mut log = log.lock().unwrap();
                let mut cursor = log.len();
                let payloads: Vec<Vec<u8>> = msgs
                    .iter()
                    .map(|msg| {
                        let payload = msg.encode_at(cursor as i64);
                        cursor += (mq_store::RECORD_HEADER_LEN + payload.len()) as u64;
                        payload
                    })
                    .collect();
                lens.extend(payloads.iter().map(|payload| payload.len()));
                let offsets = log.append_batch(&payloads)?;
                if self.sync_flush() {
                    log.sync()?;
                }
                for (mut msg, offset) in msgs.into_iter().zip(offsets) {
                    msg.physical_offset = offset.physical_offset as i64;
                    out.push(msg);
                }
            }
            (out, Some(lens))
        };
        let persist_us = started.elapsed().as_micros() as u64;
        let register_started = Instant::now();
        let mut out = Vec::with_capacity(persisted.len());
        let mut topic_cache: HashMap<String, Arc<RwLock<TopicState>>> = HashMap::new();
        for (index, msg) in persisted.into_iter().enumerate() {
            let len = encoded_lens
                .as_ref()
                .and_then(|lens| lens.get(index).copied())
                .unwrap_or_else(|| msg.encode().len());
            let physical = msg.physical_offset;
            let topic_lock = if let Some(topic) = topic_cache.get(&msg.topic) {
                Some(Arc::clone(topic))
            } else {
                let topic = self.topics.read().unwrap().get(&msg.topic).cloned();
                let topic = match topic {
                    Some(topic) => topic,
                    None => {
                        let mut topics = self.topics.write().unwrap();
                        Arc::clone(topics.entry(msg.topic.clone()).or_insert_with(|| {
                            Arc::new(RwLock::new(TopicState {
                                queues: (0..self.queue_nums)
                                    .map(|_| {
                                        RwLock::new(QueueState {
                                            messages: Vec::new(),
                                            base_offset: 0,
                                            len: 0,
                                        })
                                    })
                                    .collect(),
                            }))
                        }))
                    }
                };
                topic_cache.insert(msg.topic.clone(), Arc::clone(&topic));
                Some(topic)
            };
            out.push(self.register_message(
                msg,
                Some(physical),
                true,
                len,
                true,
                topic_lock,
                false,
                false,
            )?);
        }
        let register_us = register_started.elapsed().as_micros() as u64;
        let dedup_started = Instant::now();
        let mut dedup_groups: DedupGroups = HashMap::new();
        for msg in &out {
            dedup_groups
                .entry(dedup_shard(&msg.topic, &msg.msg_id))
                .or_default()
                .push((
                    msg.topic.clone(),
                    msg.msg_id.clone(),
                    (msg.queue_id, msg.queue_offset),
                ));
        }
        for (shard, entries) in dedup_groups {
            let mut dedup = self.dedup[shard].lock().unwrap();
            for (topic, msg_id, value) in entries {
                dedup.entry(topic).or_default().insert(msg_id, value);
            }
        }
        let dedup_us = dedup_started.elapsed().as_micros() as u64;
        let index_started = Instant::now();
        let maps_started = Instant::now();
        {
            let lock_started = Instant::now();
            let mut indexes = self.message_indexes.write();
            INDEX_MAP_LOCK_US.fetch_add(
                lock_started.elapsed().as_micros() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            if indexes.by_id.capacity().saturating_sub(indexes.by_id.len()) < out.len() {
                indexes.by_id.reserve(out.len().saturating_mul(2));
            }
            if indexes
                .by_physical
                .capacity()
                .saturating_sub(indexes.by_physical.len())
                < out.len()
            {
                indexes.by_physical.reserve(out.len().saturating_mul(2));
            }
            use std::sync::atomic::Ordering;
            for msg in &out {
                let started = Instant::now();
                indexes.by_id.insert(
                    msg.msg_id.clone(),
                    (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                );
                INDEX_MSG_MAP_US.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                let started = Instant::now();
                indexes.by_physical.insert(
                    msg.physical_offset,
                    (msg.topic.clone(), msg.queue_id, msg.queue_offset),
                );
                INDEX_PHYSICAL_MAP_US
                    .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            }
        }
        let maps_us = maps_started.elapsed().as_micros() as u64;
        let index_log_started = Instant::now();
        let payloads: Vec<Vec<u8>> = if self.index_log_enabled {
            out.iter()
                .map(|msg| {
                    encode_index_record(&msg.msg_id, &msg.topic, msg.queue_id, msg.queue_offset)
                })
                .collect()
        } else {
            Vec::new()
        };
        if !payloads.is_empty() {
            if let Some(tx) = &self.index_log_tx {
                INDEX_LOG_PENDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let _ = tx.send(payloads);
            } else if let Some(log) = self.index_log.as_ref() {
                let mut log = log.lock().unwrap();
                let _ = log.append_batch(&payloads);
            }
        }
        let index_log_us = index_log_started.elapsed().as_micros() as u64;
        let index_file_started = Instant::now();
        if let Some(index) = &self.index_file {
            let mut entries = Vec::new();
            for msg in &out {
                if msg.topic.starts_with('%') || msg.topic.starts_with("RMQ_SYS_") {
                    continue;
                }
                let timestamp = if msg.born_timestamp > 0 {
                    msg.born_timestamp
                } else {
                    mq_common::now_ms()
                };
                for key in index_keys(msg) {
                    entries.push((
                        format!("{}#{}", msg.topic, key),
                        msg.physical_offset,
                        timestamp,
                    ));
                }
            }
            if !entries.is_empty() {
                let mut index = index.lock().unwrap();
                let _ = index.put_many(&entries);
            }
        }
        let index_file_us = index_file_started.elapsed().as_micros() as u64;
        record_index_breakdown(maps_us, index_log_us, index_file_us);
        let index_us = index_started.elapsed().as_micros() as u64;
        let cq_started = Instant::now();
        self.append_cq_batch(&out, encoded_lens.as_ref());
        let cq_us = cq_started.elapsed().as_micros() as u64;
        record_apply_phases(persist_us, register_us, dedup_us, index_us, cq_us);
        Ok(out)
    }

    /// Startup restore path: populate queues and indexes but skip the
    /// per-message ConsumeQueue append. CQ files were written by the original
    /// appends; `repair_cq` rewrites them only if the lengths disagree, which
    /// removes one open+flush per replayed message.
    pub fn append_restored(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.register_message(msg, None, false, 0, true, None, true, true)
    }

    pub(super) fn append_internal(
        &self,
        mut msg: StoredMessage,
        persist: bool,
    ) -> Result<StoredMessage> {
        if self.aborted.load(Ordering::Relaxed) {
            return Err(MqError::Store(format!(
                "store is aborted: {}",
                self.abort_reason
                    .read()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| "unknown".to_string())
            )));
        }
        let shard = dedup_shard(&msg.topic, &msg.msg_id);
        let dedup_hit = {
            let dedup = self.dedup[shard].lock().unwrap();
            dedup
                .get(msg.topic.as_str())
                .and_then(|ids| ids.get(msg.msg_id.as_str()))
                .copied()
        };
        if let Some((queue_id, queue_offset)) = dedup_hit {
            let topic_lock = self.topics.read().unwrap().get(&msg.topic).cloned();
            if let Some(topic) = topic_lock {
                let topic = topic.read().unwrap();
                if let Some(existing) = topic.queues.get(queue_id as usize).and_then(|queue| {
                    queue
                        .read()
                        .unwrap()
                        .messages
                        .get(queue_offset as usize)
                        .cloned()
                }) {
                    return Ok(existing);
                }
            }
        }
        let mut persisted_offset = None;
        let mut encoded_len = 0usize;
        if persist {
            if let Some(writer) = &self.writer {
                let started = Instant::now();
                msg = writer.submit(msg)?;
                if self.sync_flush() {
                    writer.sync()?;
                }
                APPEND_WRITER_US.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
                persisted_offset = Some(msg.physical_offset);
            } else {
                let shard = msg.queue_id.rem_euclid(self.shards as i32) as usize;
                if let Some(log) = self.logs.get(shard) {
                    let mut log = log.lock().unwrap();
                    msg.physical_offset = log.len() as i64;
                    let offset = ENCODE_BUF.with(|buffer| {
                        let mut buffer = buffer.borrow_mut();
                        msg.encode_into(&mut buffer);
                        encoded_len = buffer.len();
                        log.append(&buffer)
                    })?;
                    if self.sync_flush() {
                        log.sync()?;
                    }
                    msg.physical_offset = offset.physical_offset as i64;
                    persisted_offset = Some(msg.physical_offset);
                    self.append_count.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        let register_started = Instant::now();
        let saved = self.register_message(
            msg,
            persisted_offset,
            persist,
            encoded_len,
            false,
            None,
            true,
            true,
        );
        APPEND_REGISTER_US.fetch_add(
            register_started.elapsed().as_micros() as u64,
            Ordering::Relaxed,
        );
        saved
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn register_message(
        &self,
        mut msg: StoredMessage,
        persisted_offset: Option<i64>,
        persist: bool,
        encoded_len: usize,
        defer_cq: bool,
        cached_topic: Option<Arc<RwLock<TopicState>>>,
        record_dedup: bool,
        record_indexes: bool,
    ) -> Result<StoredMessage> {
        let shard = dedup_shard(&msg.topic, &msg.msg_id);
        let topic_lock = cached_topic.unwrap_or_else(|| {
            let existing = self.topics.read().unwrap().get(&msg.topic).cloned();
            match existing {
                Some(topic) => topic,
                None => {
                    let mut topics = self.topics.write().unwrap();
                    Arc::clone(topics.entry(msg.topic.clone()).or_insert_with(|| {
                        Arc::new(RwLock::new(TopicState {
                            queues: (0..self.queue_nums)
                                .map(|_| {
                                    RwLock::new(QueueState {
                                        messages: Vec::new(),
                                        base_offset: 0,
                                        len: 0,
                                    })
                                })
                                .collect(),
                        }))
                    }))
                }
            }
        });
        let topic = topic_lock.read().unwrap();
        if msg.queue_id < 0 || msg.queue_id >= topic.queues.len() as i32 {
            return Err(MqError::Invalid(format!(
                "queue id {} out of range for topic {}",
                msg.queue_id, msg.topic
            )));
        }
        let mut queue = topic.queues[msg.queue_id as usize].write().unwrap();
        msg.queue_offset = queue.base_offset + queue.len;
        if let Some(offset) = persisted_offset {
            msg.physical_offset = offset;
        } else if persist {
            msg.physical_offset = self.next_physical.fetch_add(1, Ordering::Relaxed);
        }
        queue.messages.push(msg.clone());
        queue.len += 1;
        drop(queue);
        drop(topic);
        // CQ append takes the CQ map + per-queue CQ locks; keep it outside the
        // queue write lock so appends to different queues stop serialising
        // behind it.
        if !defer_cq {
            self.append_cq(&msg, encoded_len);
        }
        if record_dedup {
            let mut dedup = self.dedup[shard].lock().unwrap();
            match dedup.get_mut(msg.topic.as_str()) {
                Some(ids) => {
                    ids.insert(msg.msg_id.clone(), (msg.queue_id, msg.queue_offset));
                }
                None => {
                    let mut ids = HashMap::new();
                    ids.insert(msg.msg_id.clone(), (msg.queue_id, msg.queue_offset));
                    dedup.insert(msg.topic.clone(), ids);
                }
            }
        }
        if record_indexes {
            let mut indexes = self.message_indexes.write();
            indexes.by_id.insert(
                msg.msg_id.clone(),
                (msg.topic.clone(), msg.queue_id, msg.queue_offset),
            );
            indexes.by_physical.insert(
                msg.physical_offset,
                (msg.topic.clone(), msg.queue_id, msg.queue_offset),
            );
        }
        if record_indexes
            && persist
            && !msg.topic.starts_with('%')
            && !msg.topic.starts_with("RMQ_SYS_")
        {
            if let Some(index) = &self.index_file {
                let timestamp = if msg.born_timestamp > 0 {
                    msg.born_timestamp
                } else {
                    mq_common::now_ms()
                };
                let mut index = index.lock().unwrap();
                let mut key = String::with_capacity(msg.topic.len() + msg.msg_id.len() + 1);
                let mut entries: Vec<(String, i64, i64)> = Vec::new();
                for_each_index_key(&msg, |suffix| {
                    key.clear();
                    key.push_str(&msg.topic);
                    key.push('#');
                    key.push_str(suffix);
                    entries.push((key.clone(), msg.physical_offset, timestamp));
                });
                if let Err(err) = index.put_many(&entries) {
                    tracing::warn!(error = %err, "append index file failed");
                }
            }
        }
        if record_indexes {
            if let Some(log) = self.index_log.as_ref().filter(|_| self.index_log_enabled) {
                let payload =
                    encode_index_record(&msg.msg_id, &msg.topic, msg.queue_id, msg.queue_offset);
                let mut log = log.lock().unwrap();
                let _ = log.append(&payload);
            }
        }
        if self.replica_active.load(Ordering::Relaxed) {
            let replica_payload = msg.encode();
            self.broadcast_replica(&replica_payload);
        }
        if persist && self.sync_replicate.load(Ordering::Relaxed) {
            let deadline = Instant::now()
                + Duration::from_millis(self.replica_timeout_ms.load(Ordering::Relaxed));
            let quorum = self.replica_quorum.load(Ordering::Relaxed).max(1);
            let target = msg.physical_offset;
            while self.acked_replicas(target) < quorum {
                if Instant::now() >= deadline {
                    return Err(MqError::Store("replica ack timeout".into()));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.notify.notify_waiters();
        Ok(msg)
    }

    /// Build the id→(topic, queue, offset) map on first use in lazy mode. The
    /// index log is one record per message, so the first lookup pays a scan and
    /// later lookups reuse the map.
    pub(super) fn append_cq_batch(&self, msgs: &[StoredMessage], lens: Option<&Vec<usize>>) {
        let mut groups: HashMap<(String, i32), Vec<(usize, CqEntry)>> = HashMap::new();
        for (index, msg) in msgs.iter().enumerate() {
            let len = lens
                .and_then(|lens| lens.get(index).copied())
                .unwrap_or_else(|| msg.encode().len());
            let entry = CqEntry {
                commitlog_offset: msg.physical_offset,
                msg_size: len as i32,
                tag_hash: tags_code(&msg.properties),
            };
            groups
                .entry((msg.topic.clone(), msg.queue_id))
                .or_default()
                .push((index, entry));
        }
        let mut map = self.cq.write().unwrap();
        for ((topic, queue_id), entries) in groups {
            let Some(path) = self.cq_path(&topic, queue_id) else {
                continue;
            };
            if let std::collections::hash_map::Entry::Vacant(entry) =
                map.entry((topic.clone(), queue_id))
            {
                match ConsumeQueue::open_with_segment_naming(
                    &path,
                    self.cq_segment_entries.load(Ordering::Relaxed),
                    self.cq_byte_offset_names,
                ) {
                    Ok(cq) => {
                        entry.insert(Mutex::new(cq));
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "open consume queue failed");
                        continue;
                    }
                }
            }
            let Some(cq) = map.get(&(topic, queue_id)) else {
                continue;
            };
            let mut cq = cq.lock().unwrap();
            let pending: Vec<CqEntry> = entries
                .into_iter()
                .filter(|(index, _)| {
                    let offset = msgs[*index].queue_offset;
                    cq.len() as i64 <= offset
                })
                .map(|(_, entry)| entry)
                .collect();
            if let Err(err) = cq.append_batch(&pending) {
                tracing::warn!(error = %err, "append consume queue batch failed");
            }
        }
    }

    pub(super) fn append_cq(&self, msg: &StoredMessage, encoded_len: usize) {
        // One key allocation per append; the CQ path (and its topic-dir
        // escaping) is only needed when the handle is not cached yet.
        let key = (msg.topic.clone(), msg.queue_id);
        // Fast path: the handle is already cached, so a read lock plus the
        // per-queue mutex is enough. Holding the global write lock for the file
        // write serialised every append in the broker.
        {
            let map = self.cq.read().unwrap();
            if let Some(cq) = map.get(&key) {
                Self::append_cq_entry(cq, msg, encoded_len);
                return;
            }
        }
        let mut map = self.cq.write().unwrap();
        if !map.contains_key(&key) {
            let Some(path) = self.cq_path(&msg.topic, msg.queue_id) else {
                return;
            };
            match ConsumeQueue::open_with_segment_naming(
                &path,
                self.cq_segment_entries.load(Ordering::Relaxed),
                self.cq_byte_offset_names,
            ) {
                Ok(cq) => {
                    map.insert(key.clone(), Mutex::new(cq));
                }
                Err(err) => {
                    tracing::warn!(error = %err, "open consume queue failed");
                    return;
                }
            }
        }
        if let Some(cq) = map.get(&key) {
            Self::append_cq_entry(cq, msg, encoded_len);
        }
    }

    fn append_cq_entry(cq: &Mutex<ConsumeQueue>, msg: &StoredMessage, encoded_len: usize) {
        let mut cq = cq.lock().unwrap();
        if cq.len() as i64 <= msg.queue_offset {
            let entry = CqEntry {
                commitlog_offset: msg.physical_offset,
                msg_size: if encoded_len == 0 {
                    msg.encode().len() as i32
                } else {
                    encoded_len as i32
                },
                tag_hash: tags_code(&msg.properties),
            };
            if let Err(err) = cq.append(entry) {
                tracing::warn!(error = %err, "append consume queue failed");
            }
        }
    }
}
