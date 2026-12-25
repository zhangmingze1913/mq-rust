//! Append and topic-registration paths, including consume-queue writes.
//! 追加与 topic 注册路径，包括 ConsumeQueue 写入。

use super::*;
use std::cell::RefCell;

type TopicCacheEntry = (usize, u64, String, Arc<RwLock<TopicState>>);
type CqCacheEntry = (usize, u64, String, Vec<(i32, CqHandle)>);

thread_local! {
    /// Last topic Arc resolved by this thread for the single-message SEND path.
    /// Avoids a global topics RwLock read + HashMap lookup on every append.
    static LAST_TOPIC: RefCell<Option<TopicCacheEntry>> = const { RefCell::new(None) };
    /// Last topic's CQ handles for the single-message SEND path. Avoids the
    /// global cq RwLock and nested HashMap lookups on every append.
    static LAST_CQ: RefCell<Option<CqCacheEntry>> = const { RefCell::new(None) };
}

impl BrokerStore {
    pub fn append(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.append_internal(msg, true)
    }

    /// LITE writes its bind-topic message and `%LMQ%` shadow consecutively.
    /// Keep the exact two-record layout while sharing one CommitLog write,
    /// then register each message through the normal single-append path.
    /// Any non-standard case falls back to the original two appends.
    pub fn append_lite_pair(
        &self,
        bind: StoredMessage,
        shadow: StoredMessage,
    ) -> Result<StoredMessage> {
        let bind_shard = bind.queue_id.rem_euclid(self.shards as i32) as usize;
        let shadow_shard = shadow.queue_id.rem_euclid(self.shards as i32) as usize;
        let bind_dedup_shard = dedup_shard(&bind.topic, &bind.msg_id);
        let duplicate = self.dedup[bind_dedup_shard]
            .lock()
            .get(bind.topic.as_str())
            .is_some_and(|ids| ids.contains_key(bind.msg_id.as_str()));
        if self.writer.is_some()
            || bind_shard != shadow_shard
            || self.logs.get(bind_shard).is_none()
            || duplicate
        {
            let saved = self.append(bind)?;
            if let Err(err) = self.append(shadow) {
                tracing::warn!(%err, "lite LMQ fallback multi-dispatch failed");
            }
            return Ok(saved);
        }
        let shadow_dedup_shard = dedup_shard(&shadow.topic, &shadow.msg_id);
        let log = self.logs.get(bind_shard).unwrap();
        let mut log = log.lock();
        let cursor = log.len();
        let (first_result, second_result, first_len, second_len) = ENCODE_BUF.with(|first_buf| {
            let mut first_buf = first_buf.borrow_mut();
            ENCODE_BUF_SECOND.with(|second_buf| -> Result<_> {
                let mut second_buf = second_buf.borrow_mut();
                bind.encode_at_into(cursor as i64, &mut first_buf);
                let second_offset = cursor
                    + (mq_store::RECORD_HEADER_LEN + first_buf.len()) as u64;
                shadow.encode_at_into(second_offset as i64, &mut second_buf);
                let (first_result, second_result) =
                    log.append_pair(&first_buf, &second_buf)?;
                Ok((
                    first_result,
                    second_result,
                    first_buf.len(),
                    second_buf.len(),
                ))
            })
        })?;
        if self.sync_flush() {
            log.sync()?;
        }
        drop(log);
        let saved = self.register_message(
            bind,
            Some(first_result.physical_offset as i64),
            true,
            first_len,
            false,
            None,
            true,
            true,
            Some(bind_dedup_shard),
        )?;
        if let Err(err) = self.register_message(
            shadow,
            Some(second_result.physical_offset as i64),
            true,
            second_len,
            false,
            None,
            true,
            true,
            Some(shadow_dedup_shard),
        ) {
            tracing::warn!(topic = %saved.topic, %err, "lite LMQ multi-dispatch registration failed");
        }
        Ok(saved)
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
                let mut log = log.lock();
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
                        let fresh = Arc::new(RwLock::new(
                            self.empty_topic_state(self.queue_nums() as usize),
                        ));
                        let mut topics = self.topics.write().unwrap();
                        Arc::clone(topics.entry(msg.topic.clone()).or_insert(fresh))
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
                false,
                topic_lock,
                false,
                false,
                None,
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
            let mut dedup = self.dedup[shard].lock();
            for (topic, msg_id, value) in entries {
                dedup.entry(topic).or_default().insert(msg_id, value);
            }
        }
        let dedup_us = dedup_started.elapsed().as_micros() as u64;
        let index_started = Instant::now();
        let maps_started = Instant::now();
        {
            let lock_started = Instant::now();
            let indexes = &self.message_indexes;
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
                let mut log = log.lock();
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
                let mut index = index.lock();
                let _ = index.put_many(&entries);
            }
        }
        let index_file_us = index_file_started.elapsed().as_micros() as u64;
        record_index_breakdown(maps_us, index_log_us, index_file_us);
        let index_us = index_started.elapsed().as_micros() as u64;
        let cq_us = 0;
        record_apply_phases(persist_us, register_us, dedup_us, index_us, cq_us);
        Ok(out)
    }

    /// Startup restore path: populate queues and indexes but skip the
    /// per-message ConsumeQueue append. CQ files were written by the original
    /// appends; `repair_cq` rewrites them only if the lengths disagree, which
    /// removes one open+flush per replayed message.
    pub fn append_restored(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.register_message(msg, None, false, 0, true, None, true, true, None)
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
            let dedup = self.dedup[shard].lock();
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
                    let offset = ENCODE_BUF.with(|buffer| {
                        let mut buffer = buffer.borrow_mut();
                        msg.encode_into(&mut buffer);
                        encoded_len = buffer.len();
                        let mut log = log.lock();
                        msg.physical_offset = log.len() as i64;
                        buffer
                            [mq_protocol::message::PHYSICAL_OFFSET_FIELD_OFFSET
                                ..mq_protocol::message::PHYSICAL_OFFSET_FIELD_OFFSET + 8]
                            .copy_from_slice(&msg.physical_offset.to_be_bytes());
                        FRAME_BUF.with(|frame| {
                            let mut frame = frame.borrow_mut();
                            log.append_buffered(&buffer, &mut frame)
                        })
                    })?;
                    if self.sync_flush() {
                        log.lock().sync()?;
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
            Some(shard),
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
        dedup_shard_hint: Option<usize>,
    ) -> Result<StoredMessage> {
        let shard = dedup_shard_hint.unwrap_or_else(|| dedup_shard(&msg.topic, &msg.msg_id));
        let topic_lock = cached_topic.unwrap_or_else(|| {
            let store_id = self.store_id as usize;
            let generation = self.topics_generation.load(Ordering::Relaxed);
            let cached = LAST_TOPIC.with(|cell| {
                cell.borrow()
                    .as_ref()
                    .filter(|(cached_store, cached_generation, name, _)| {
                        *cached_store == store_id
                            && *cached_generation == generation
                            && name == &msg.topic
                    })
                    .map(|(_, _, _, topic)| Arc::clone(topic))
            });
            if let Some(topic) = cached {
                return topic;
            }
            let existing = self.topics.read().unwrap().get(&msg.topic).cloned();
            let topic = match existing {
                Some(topic) => topic,
                None => {
                    let fresh =
                        Arc::new(RwLock::new(self.empty_topic_state(self.queue_nums() as usize)));
                    let mut topics = self.topics.write().unwrap();
                    Arc::clone(topics.entry(msg.topic.clone()).or_insert(fresh))
                }
            };
            LAST_TOPIC.with(|cell| {
                *cell.borrow_mut() =
                    Some((store_id, generation, msg.topic.clone(), Arc::clone(&topic)));
            });
            topic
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
        // Keep queue_offset assignment and the CQ append in the same critical
        // section: CQ is a dense append-only log, so concurrent senders must
        // not be able to write entries in a different order than the offsets
        // assigned under this lock.
        if !defer_cq {
            let cq_started = Instant::now();
            self.append_cq(&msg, encoded_len);
            APPEND_CQ_US.fetch_add(
                cq_started.elapsed().as_micros() as u64,
                Ordering::Relaxed,
            );
        }
        drop(queue);
        drop(topic);
        if record_dedup {
            let dedup_started = Instant::now();
            let mut dedup = self.dedup[shard].lock();
            match dedup.get_mut(msg.topic.as_str()) {
                Some(ids) => {
                    ids.insert(msg.msg_id.clone(), (msg.queue_id, msg.queue_offset));
                }
                None => {
                    let mut ids: FastStringMap<(i32, i64)> = Default::default();
                    ids.insert(msg.msg_id.clone(), (msg.queue_id, msg.queue_offset));
                    dedup.insert(msg.topic.clone(), ids);
                }
            }
            APPEND_DEDUP_US.fetch_add(
                dedup_started.elapsed().as_micros() as u64,
                Ordering::Relaxed,
            );
        }
        if record_indexes {
            let maps_started = Instant::now();
            let indexes = &self.message_indexes;
            indexes.by_id.insert(
                msg.msg_id.clone(),
                (msg.topic.clone(), msg.queue_id, msg.queue_offset),
            );
            INDEX_MAPS_US.fetch_add(
                maps_started.elapsed().as_micros() as u64,
                Ordering::Relaxed,
            );
        }
        if record_indexes
            && persist
            && !msg.topic.starts_with('%')
            && !msg.topic.starts_with("RMQ_SYS_")
        {
            if let Some(index) = &self.index_file {
                let index_started = Instant::now();
                let timestamp = if msg.born_timestamp > 0 {
                    msg.born_timestamp
                } else {
                    mq_common::now_ms()
                };
                let mut index = index.lock();
                if mq_protocol::message::property_value_ref(&msg.properties, "KEYS").is_none() {
                    if let Err(err) = index.put_topic_key(
                        &msg.topic,
                        &msg.msg_id,
                        msg.physical_offset,
                        timestamp,
                    ) {
                        tracing::warn!(error = %err, "append index file failed");
                    }
                } else {
                    let mut key =
                        String::with_capacity(msg.topic.len() + msg.msg_id.len() + 1);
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
                INDEX_FILE_US.fetch_add(
                    index_started.elapsed().as_micros() as u64,
                    Ordering::Relaxed,
                );
            }
        }
        if record_indexes {
            if let Some(log) = self.index_log.as_ref().filter(|_| self.index_log_enabled) {
                let log_started = Instant::now();
                let mut log = log.lock();
                let _ = INDEX_LOG_BUF.with(|payload| {
                    let mut payload = payload.borrow_mut();
                    encode_index_record_into(
                        &msg.msg_id,
                        &msg.topic,
                        msg.queue_id,
                        msg.queue_offset,
                        &mut payload,
                    );
                    FRAME_BUF.with(|frame| {
                        let mut frame = frame.borrow_mut();
                        log.append_buffered(&payload, &mut frame)
                    })
                });
                INDEX_LOG_US.fetch_add(
                    log_started.elapsed().as_micros() as u64,
                    Ordering::Relaxed,
                );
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
    pub(super) fn append_cq(&self, msg: &StoredMessage, encoded_len: usize) {
        // Nested maps allow a borrowed topic lookup: the hot path allocates no
        // String key (the CQ path and escaping are only needed on cache miss).
        let store_id = self.store_id as usize;
        let generation = self.topics_generation.load(Ordering::Relaxed);
        let buffer_limit = if self.lazy { 0 } else { 256 };
        let cached = LAST_CQ.with(|cell| {
            cell.borrow()
                .as_ref()
                .filter(|(cached_store, cached_generation, topic, _)| {
                    *cached_store == store_id
                        && *cached_generation == generation
                        && topic == &msg.topic
                })
                .and_then(|(_, _, _, queues)| {
                    queues
                        .iter()
                        .find(|(queue_id, _)| *queue_id == msg.queue_id)
                        .map(|(_, cq)| Arc::clone(cq))
                })
        });
        if let Some(cq) = cached {
            Self::append_cq_entry(&cq, msg, encoded_len, buffer_limit);
            return;
        }
        // Fast path: the handle is already cached, so a read lock plus the
        // per-queue mutex is enough. Holding the global write lock for the file
        // write serialised every append in the broker.
        {
            let map = self.cq.read().unwrap();
            if let Some(cq) = map
                .get(msg.topic.as_str())
                .and_then(|queues| queues.get(&msg.queue_id))
            {
                let cq = Arc::clone(cq);
                Self::remember_cq(store_id, generation, &msg.topic, msg.queue_id, Arc::clone(&cq));
                Self::append_cq_entry(&cq, msg, encoded_len, buffer_limit);
                return;
            }
        }
        let mut map = self.cq.write().unwrap();
        let queues = map.entry(msg.topic.clone()).or_default();
        if let std::collections::hash_map::Entry::Vacant(entry) = queues.entry(msg.queue_id) {
            let Some(path) = self.cq_path(&msg.topic, msg.queue_id) else {
                return;
            };
            match ConsumeQueue::open_with_segment_naming(
                &path,
                self.cq_segment_entries.load(Ordering::Relaxed),
                self.cq_byte_offset_names,
            ) {
                Ok(cq) => {
                    entry.insert(Arc::new(Mutex::new(cq)));
                }
                Err(err) => {
                    tracing::warn!(error = %err, "open consume queue failed");
                    return;
                }
            }
        }
        if let Some(cq) = queues.get(&msg.queue_id) {
            let cq = Arc::clone(cq);
            Self::remember_cq(store_id, generation, &msg.topic, msg.queue_id, cq.clone());
            Self::append_cq_entry(&cq, msg, encoded_len, buffer_limit);
        }
    }

    fn remember_cq(
        store_id: usize,
        generation: u64,
        topic: &str,
        queue_id: i32,
        cq: Arc<Mutex<ConsumeQueue>>,
    ) {
        LAST_CQ.with(|cell| {
            let mut cell = cell.borrow_mut();
            let same_topic = cell.as_ref().is_some_and(|(s, g, t, _)| {
                *s == store_id && *g == generation && t == topic
            });
            if same_topic {
                let queues = &mut cell.as_mut().expect("checked above").3;
                if let Some((_, handle)) = queues.iter_mut().find(|(q, _)| *q == queue_id) {
                    *handle = cq;
                } else {
                    queues.push((queue_id, cq));
                }
            } else {
                *cell = Some((store_id, generation, topic.to_string(), vec![(queue_id, cq)]));
            }
        });
    }

    fn append_cq_entry(
        cq: &Mutex<ConsumeQueue>,
        msg: &StoredMessage,
        encoded_len: usize,
        buffer_limit: usize,
    ) {
        let mut cq = cq.lock().unwrap();
        cq.set_buffer_limit(buffer_limit);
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
