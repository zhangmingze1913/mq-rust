//! Half-message transactions and delayed-message scheduling.

use super::*;

impl BrokerStore {
    pub fn prepare_half(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.prepare_half_mode(msg, true)
    }

    /// Prepare half messages in one gRPC request. Event bytes are appended for
    /// every message and flushed once by `sync_half_log` before the response is
    /// acknowledged, so each returned receipt is still backed by fsynced data.
    pub fn prepare_half_deferred(&self, msg: StoredMessage) -> Result<StoredMessage> {
        self.prepare_half_mode(msg, false)
    }

    pub fn sync_half_log(&self) -> Result<()> {
        if let Some(log) = &self.half_log {
            log.lock().unwrap().sync()?;
        }
        Ok(())
    }

    fn prepare_half_mode(&self, mut msg: StoredMessage, sync_event: bool) -> Result<StoredMessage> {
        if msg.queue_id < 0 || msg.queue_id >= self.queue_nums() {
            msg.queue_id = 0;
        }
        msg.queue_offset = 0;
        msg.physical_offset = 0;
        let created_at_ms = mq_common::now_ms();
        if let Some(existing) = self.half.read().unwrap().get(&msg.msg_id) {
            return Ok(existing.msg.clone());
        }
        if sync_event {
            self.persist_half_event(&msg, "prepared", created_at_ms)?;
        } else {
            self.append_half_event(&msg, "prepared", created_at_ms)?;
        }
        let mut half_msg = msg.clone();
        half_msg.topic = mq_txn::HALF_TOPIC.to_string();
        half_msg.queue_id = 0;
        half_msg.queue_offset = 0;
        half_msg.physical_offset = 0;
        half_msg.properties = append_property(&half_msg.properties, "REAL_TOPIC", &msg.topic);
        half_msg.properties = append_property(
            &half_msg.properties,
            "REAL_QUEUE_ID",
            &msg.queue_id.to_string(),
        );
        half_msg.properties = append_property(
            &half_msg.properties,
            "REAL_QUEUE_OFFSET",
            &msg.queue_offset.to_string(),
        );
        self.append_internal(half_msg, true)?;
        self.half.write().unwrap().insert(
            msg.msg_id.clone(),
            HalfEntry {
                msg: msg.clone(),
                created_at_ms,
                check_count: 0,
                last_check_ms: 0,
            },
        );
        Ok(msg)
    }

    pub fn find_half(&self, tx_id: &str, msg_id: &str) -> Option<StoredMessage> {
        let half = self.half.read().unwrap();
        half.get(tx_id)
            .or_else(|| half.get(msg_id))
            .map(|entry| entry.msg.clone())
    }

    pub fn commit_half(&self, tx_id: &str, msg_id: &str) -> Result<Option<StoredMessage>> {
        let mut half = self.half.write().unwrap();
        let key = if half.contains_key(tx_id) {
            tx_id.to_string()
        } else if half.contains_key(msg_id) {
            msg_id.to_string()
        } else {
            return Ok(None);
        };
        let entry = half.remove(&key).unwrap();
        drop(half);
        self.persist_half_event(&entry.msg, "committed", entry.created_at_ms)?;
        self.append(entry.msg).map(Some)
    }

    pub fn pending_half_count(&self) -> usize {
        self.half.read().unwrap().len()
    }

    pub fn rollback_half(&self, tx_id: &str, msg_id: &str) -> bool {
        let mut half = self.half.write().unwrap();
        let key = if half.contains_key(tx_id) {
            tx_id.to_string()
        } else if half.contains_key(msg_id) {
            msg_id.to_string()
        } else {
            return false;
        };
        let entry = half.remove(&key).unwrap();
        drop(half);
        let _ = self.persist_half_event(&entry.msg, "rolled_back", entry.created_at_ms);
        true
    }

    /// Roll back half messages older than `timeout_ms`. Returns affected tx ids.
    pub fn expire_half(&self, timeout_ms: i64) -> Vec<String> {
        let now = mq_common::now_ms();
        let expired: Vec<String> = self
            .half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| now.saturating_sub(entry.created_at_ms) >= timeout_ms)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            self.rollback_half(id, id);
        }
        expired
    }

    pub fn schedule_delay(&self, msg: StoredMessage, due_at_ms: i64) {
        self.persist_delay_event(&msg, due_at_ms, "scheduled");
        if self.schedule_recalled.write().unwrap().remove(&msg.msg_id) {
            self.persist_schedule_recalled();
        }
        // 4.9.8 keeps delayed payloads under SCHEDULE_TOPIC_XXXX with the delay
        // level as queue id and REAL_TOPIC/REAL_QUEUE_ID in the properties.
        // Mirror that so admin tools and migrations see the same layout; the
        // in-memory queue below still drives the actual delivery.
        let delay_ms = (due_at_ms - mq_common::now_ms()).max(0);
        let level = schedule_level_for_delay_ms(delay_ms);
        let mut properties = String::with_capacity(
            msg.properties.len() + msg.topic.len() + 80,
        );
        properties.push_str(&msg.properties);
        properties.push_str("REAL_TOPIC\u{1}");
        properties.push_str(&msg.topic);
        properties.push('\u{2}');
        use std::fmt::Write as _;
        let _ = write!(
            properties,
            "REAL_QUEUE_ID\u{1}{}\u{2}DELAY_LEVEL\u{1}{}\u{2}",
            msg.queue_id, level
        );
        let scheduled = StoredMessage {
            msg_id: msg.msg_id.clone(),
            topic: SCHEDULE_TOPIC.to_string(),
            queue_id: level - 1,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: msg.sys_flag,
            flag: msg.flag,
            born_timestamp: msg.born_timestamp,
            born_host: msg.born_host,
            born_port: msg.born_port,
            store_timestamp: msg.store_timestamp,
            store_host: msg.store_host,
            store_port: msg.store_port,
            reconsume_times: msg.reconsume_times,
            prepared_transaction_offset: msg.prepared_transaction_offset,
            body: msg.body.clone(),
            properties,
        };
        let _ = self.append(scheduled);
        #[cfg(feature = "rocksdb")]
        super::timer_timeline_insert(&msg.msg_id, due_at_ms);
        self.delayed
            .write()
            .unwrap()
            .insert(msg.msg_id.clone(), (msg, due_at_ms));
    }

    /// Rebuild the in-memory delay queue from the persisted
    /// `SCHEDULE_TOPIC_XXXX` copies (4.9.8 restarts by re-scanning that topic).
    /// The due time is `store_timestamp + delayLevel`; `REAL_*` properties are
    /// stripped so consumers of the real topic never see them.
    pub fn recover_delayed_from_schedule(&self) -> usize {
        let mut recovered = 0usize;
        for queue_id in 0..self.queue_nums() {
            let max = self.max_offset(SCHEDULE_TOPIC, queue_id);
            if max <= 0 {
                continue;
            }
            let Ok((messages, _, _)) = self.read(SCHEDULE_TOPIC, queue_id, 0, max as usize) else {
                continue;
            };
            for message in messages {
                let mut real_topic = String::new();
                let mut real_queue = 0i32;
                let mut level = 0i32;
                let mut kept = String::new();
                for pair in message.properties.split('\u{2}').filter(|p| !p.is_empty()) {
                    let Some((key, value)) = pair.split_once('\u{1}') else {
                        continue;
                    };
                    match key {
                        "REAL_TOPIC" => real_topic = value.to_string(),
                        "REAL_QUEUE_ID" => real_queue = value.parse().unwrap_or(0),
                        "DELAY_LEVEL" => level = value.parse().unwrap_or(0),
                        _ => {
                            kept.push_str(key);
                            kept.push('\u{1}');
                            kept.push_str(value);
                            kept.push('\u{2}');
                        }
                    }
                }
                if real_topic.is_empty() || !(1..=18).contains(&level) {
                    continue;
                }
                if self
                    .schedule_recalled
                    .read()
                    .unwrap()
                    .contains(&message.msg_id)
                {
                    continue;
                }
                let delay_ms = DELAY_LEVEL_SECONDS[(level - 1) as usize] * 1_000;
                let due_at = message.store_timestamp + delay_ms;
                let restored = StoredMessage {
                    topic: real_topic,
                    queue_id: real_queue,
                    queue_offset: 0,
                    physical_offset: 0,
                    properties: kept,
                    ..message
                };
                self.delayed
                    .write()
                    .unwrap()
                    .entry(restored.msg_id.clone())
                    .or_insert((restored, due_at));
                recovered += 1;
            }
        }
        recovered
    }

    /// Cancel a scheduled delay message before it is delivered.
    pub fn cancel_delay(&self, msg_id: &str) -> Option<StoredMessage> {
        let removed = self.delayed.write().unwrap().remove(msg_id);
        #[cfg(feature = "rocksdb")]
        if let Some((_, due_at_ms)) = &removed {
            super::timer_timeline_remove(msg_id, *due_at_ms);
        }
        if let Some((msg, due_at_ms)) = &removed {
            self.persist_delay_event(msg, *due_at_ms, "recalled");
        }
        if removed.is_some() {
            // Tombstone the persisted schedule copy so a restart does not
            // resurrect a recalled delay.
            self.schedule_recalled
                .write()
                .unwrap()
                .insert(msg_id.to_string());
            self.persist_schedule_recalled();
        }
        removed.map(|(msg, _)| msg)
    }

    pub fn due_delayed(&self, now_ms: i64) -> Vec<StoredMessage> {
        #[allow(unused_mut)]
        let mut due: Vec<String> = self
            .delayed
            .read()
            .unwrap()
            .iter()
            .filter(|(_, (_, due))| *due <= now_ms)
            .map(|(id, _)| id.clone())
            .collect();
        #[cfg(feature = "rocksdb")]
        {
            if let Some(timeline_due) = super::timer_timeline_due(now_ms) {
                for id in timeline_due {
                    if !due.contains(&id) {
                        due.push(id);
                    }
                }
            }
        }
        let mut out = Vec::with_capacity(due.len());
        let mut delayed = self.delayed.write().unwrap();
        for id in due {
            if let Some((msg, due_at_ms)) = delayed.remove(&id) {
                self.persist_delay_event(&msg, due_at_ms, "delivered");
                out.push(msg);
            }
        }
        out
    }

    /// Re-insert recovered delays into the RocksDB timeline.
    /// 将恢复出的延迟消息重新写入 RocksDB 时间线。
    #[cfg(feature = "rocksdb")]
    pub(crate) fn rebuild_timer_timeline(&self) {
        let delayed = self.delayed.read().unwrap();
        for (id, (_, due_at_ms)) in delayed.iter() {
            super::timer_timeline_insert(id, *due_at_ms);
        }
    }

    pub(super) fn persist_delay_event(&self, msg: &StoredMessage, due_at_ms: i64, state: &str) {
        let Some(log) = &self.delay_log else {
            return;
        };
        #[derive(serde::Serialize)]
        struct DelayEventRef<'a> {
            msg: &'a StoredMessage,
            due_at_ms: i64,
            state: &'a str,
        }
        let event = DelayEventRef { msg, due_at_ms, state };
        if let Ok(payload) = serde_json::to_vec(&event) {
            let mut log = log.lock().unwrap();
            let _ = log.append(&payload);
        }
    }

    /// Half messages due for another check-back.
    pub fn due_half(&self, min_age_ms: i64, backoff_ms: i64, max_check: u32) -> Vec<StoredMessage> {
        let now = mq_common::now_ms();
        let done = self.op_done.read().unwrap();
        self.half
            .read()
            .unwrap()
            .values()
            .filter(|entry| {
                !done.contains(&entry.msg.msg_id)
                    && entry.check_count < max_check
                    && now.saturating_sub(entry.created_at_ms) >= min_age_ms
                    && (entry.last_check_ms == 0
                        || now.saturating_sub(entry.last_check_ms) >= backoff_ms)
            })
            .map(|entry| entry.msg.clone())
            .collect()
    }

    pub fn is_op_done(&self, msg_id: &str) -> bool {
        self.op_done.read().unwrap().contains(msg_id)
    }

    /// `RESUME_CHECK_HALF_MESSAGE(323)`: reset a half message's check counter so
    /// the transaction checker picks it up again immediately.
    pub fn resume_half(&self, msg_id: &str) -> bool {
        let mut half = self.half.write().unwrap();
        match half.get_mut(msg_id) {
            Some(entry) => {
                entry.check_count = 0;
                entry.last_check_ms = 0;
                entry.created_at_ms = mq_common::now_ms();
                true
            }
            None => false,
        }
    }

    pub fn mark_checked(&self, tx_id: &str) {
        if let Some(entry) = self.half.write().unwrap().get_mut(tx_id) {
            entry.check_count = entry.check_count.saturating_add(1);
            entry.last_check_ms = mq_common::now_ms();
        }
    }

    pub fn pending_half(&self) -> Vec<HalfStatus> {
        let now = mq_common::now_ms();
        let done = self.op_done.read().unwrap();
        self.half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| !done.contains(&entry.msg.msg_id))
            .map(|(id, entry)| HalfStatus {
                tx_id: id.clone(),
                topic: entry.msg.topic.clone(),
                created_at_ms: entry.created_at_ms,
                check_count: entry.check_count,
                age_ms: now.saturating_sub(entry.created_at_ms),
            })
            .collect()
    }

    pub fn pending_count(&self) -> usize {
        self.half.read().unwrap().len()
    }

    /// Roll back Half messages whose check count reached `max_check`.
    pub fn expire_exhausted(&self, max_check: u32) -> Vec<String> {
        let expired: Vec<String> = self
            .half
            .read()
            .unwrap()
            .iter()
            .filter(|(_, entry)| entry.check_count >= max_check)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &expired {
            self.rollback_half(id, id);
        }
        expired
    }

    pub(super) fn persist_half_event(
        &self,
        msg: &StoredMessage,
        state: &str,
        created_at_ms: i64,
    ) -> Result<()> {
        self.append_half_event(msg, state, created_at_ms)?;
        if let Some(log) = &self.half_log {
            log.lock().unwrap().sync()?;
        }
        if state != "prepared" {
            self.op_done.write().unwrap().insert(msg.msg_id.clone());
            if let Some(op_log) = &self.op_log {
                let op = OpEvent {
                    msg_id: msg.msg_id.clone(),
                    state: state.to_string(),
                    created_at_ms,
                    half_topic: mq_txn::HALF_TOPIC.to_string(),
                };
                if let Ok(op_payload) = serde_json::to_vec(&op) {
                    let mut op_log = op_log.lock().unwrap();
                    op_log.append(&op_payload)?;
                    op_log.sync()?;
                }
                let mut op_msg = msg.clone();
                op_msg.msg_id = mq_protocol::message::new_msg_id();
                op_msg.topic = mq_txn::OP_TOPIC.to_string();
                op_msg.queue_id = 0;
                op_msg.queue_offset = 0;
                op_msg.physical_offset = 0;
                op_msg.body = Bytes::from(format!("{}:{}", msg.msg_id, state).into_bytes());
                op_msg.properties = format!(
                    "HALF_MSG_ID\u{1}{}\u{2}HALF_STATE\u{1}{}\u{2}",
                    msg.msg_id, state
                );
                self.append_internal(op_msg, true)?;
            }
        }
        Ok(())
    }

    /// Serialize and append a half event without forcing a device sync.
    pub(super) fn append_half_event(
        &self,
        msg: &StoredMessage,
        state: &str,
        created_at_ms: i64,
    ) -> Result<()> {
        let Some(log) = &self.half_log else {
            return Ok(());
        };
        let event = HalfEvent {
            msg: msg.clone(),
            state: state.to_string(),
            created_at_ms,
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|e| MqError::Store(format!("encode half event: {e}")))?;
        log.lock().unwrap().append(&payload)?;
        Ok(())
    }
}
