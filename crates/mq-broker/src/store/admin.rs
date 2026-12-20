//! Admin metadata: topics, permissions, subscription groups and offsets.

use super::*;

impl BrokerStore {
    pub fn topic_names(&self) -> Vec<String> {
        self.topics.read().unwrap().keys().cloned().collect()
    }

    pub fn subscription_groups(&self) -> Vec<String> {
        let mut groups: Vec<String> = self
            .consumers
            .read()
            .unwrap()
            .keys()
            .cloned()
            .chain(
                self.subscriptions
                    .read()
                    .unwrap()
                    .keys()
                    .map(|(g, _)| g.clone()),
            )
            .chain(self.extra_groups.read().unwrap().iter().cloned())
            .collect();
        groups.sort();
        groups.dedup();
        groups
    }

    /// Set whether `group` may read `topic`; `true` marks it forbidden.
    pub fn set_group_forbidden(&self, group: &str, topic: &str, forbidden: bool) {
        let mut table = self.forbidden.write().unwrap();
        if forbidden {
            table.insert((group.to_string(), topic.to_string()), true);
        } else {
            table.remove(&(group.to_string(), topic.to_string()));
        }
        drop(table);
        self.persist_admin_meta();
    }

    pub fn group_forbidden(&self, group: &str, topic: &str) -> bool {
        self.forbidden
            .read()
            .unwrap()
            .get(&(group.to_string(), topic.to_string()))
            .copied()
            .unwrap_or(false)
    }

    /// Persist the static-topic queue mapping (`hostedQueues`) for a topic.
    pub fn set_static_mapping(&self, topic: &str, mapping: serde_json::Value) {
        self.static_mappings
            .write()
            .unwrap()
            .insert(topic.to_string(), mapping);
        self.persist_admin_meta();
    }

    pub fn static_mapping(&self, topic: &str) -> Option<serde_json::Value> {
        self.static_mappings.read().unwrap().get(topic).cloned()
    }

    pub fn create_subscription_group(&self, group: &str) {
        self.extra_groups.write().unwrap().insert(group.to_string());
        self.persist_admin_meta();
    }

    /// Replace the stored attributes for a subscription group.
    pub fn set_group_attributes(&self, group: &str, attributes: HashMap<String, String>) {
        self.extra_groups.write().unwrap().insert(group.to_string());
        if attributes.is_empty() {
            self.group_attributes.write().unwrap().remove(group);
        } else {
            self.group_attributes
                .write()
                .unwrap()
                .insert(group.to_string(), attributes);
        }
        self.persist_admin_meta();
    }

    pub fn group_attributes(&self, group: &str) -> HashMap<String, String> {
        self.group_attributes
            .read()
            .unwrap()
            .get(group)
            .cloned()
            .unwrap_or_default()
    }

    pub fn group_attribute(&self, group: &str, key: &str) -> Option<String> {
        self.group_attributes
            .read()
            .unwrap()
            .get(group)
            .and_then(|attributes| attributes.get(key))
            .cloned()
    }

    pub fn group_consume_enabled(&self, group: &str) -> bool {
        self.group_attribute(group, "consume.enable")
            .map(|value| value != "false")
            .unwrap_or(true)
    }

    pub fn group_consume_orderly(&self, group: &str) -> bool {
        self.group_attribute(group, "consume.message.orderly")
            .map(|value| value == "true")
            .unwrap_or(false)
    }

    pub fn delete_subscription_group(&self, group: &str) {
        self.extra_groups.write().unwrap().remove(group);
        self.group_attributes.write().unwrap().remove(group);
        self.consumers.write().unwrap().remove(group);
        self.subscriptions
            .write()
            .unwrap()
            .retain(|(g, _), _| g != group);
        self.forbidden
            .write()
            .unwrap()
            .retain(|(g, _), _| g != group);
        self.offsets
            .write()
            .unwrap()
            .retain(|key, _| key.group != group);
        self.persist_admin_meta();
    }

    pub(super) fn admin_meta_path(&self) -> Option<PathBuf> {
        self.cq_root
            .as_ref()
            .map(|root| root.join("admin_meta.json"))
    }

    pub(super) fn persist_admin_meta(&self) {
        let Some(path) = self.admin_meta_path() else {
            return;
        };
        let forbidden: Vec<Vec<String>> = self
            .forbidden
            .read()
            .unwrap()
            .keys()
            .map(|(group, topic)| vec![group.clone(), topic.clone()])
            .collect();
        let static_mappings = self.static_mappings.read().unwrap().clone();
        let topic_message_types = self.topic_message_types.read().unwrap().clone();
        let group_attributes = self.group_attributes.read().unwrap().clone();
        let body = serde_json::json!({
            "topics": self.topic_names(),
            "groups": self.subscription_groups(),
            "forbidden": forbidden,
            "staticMappings": static_mappings,
            "topicMessageTypes": topic_message_types,
            "groupAttributes": group_attributes,
        });
        if let Ok(bytes) = serde_json::to_vec(&body) {
            let _ = std::fs::write(path, bytes);
        }
    }

    pub fn load_admin_meta(&self) {
        let Some(path) = self.admin_meta_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(path) else {
            return;
        };
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return;
        };
        if let Some(topics) = value.get("topics").and_then(|v| v.as_array()) {
            for topic in topics.iter().filter_map(|v| v.as_str()) {
                let fresh = Arc::new(RwLock::new(self.empty_topic_state(self.queue_nums() as usize)));
                let mut topics = self.topics.write().unwrap();
                topics.entry(topic.to_string()).or_insert(fresh);
            }
        }
        if let Some(pairs) = value.get("forbidden").and_then(|v| v.as_array()) {
            let mut table = self.forbidden.write().unwrap();
            for pair in pairs {
                if let (Some(group), Some(topic)) = (
                    pair.get(0).and_then(|v| v.as_str()),
                    pair.get(1).and_then(|v| v.as_str()),
                ) {
                    table.insert((group.to_string(), topic.to_string()), true);
                }
            }
        }
        if let Some(mappings) = value.get("staticMappings").and_then(|v| v.as_object()) {
            let mut table = self.static_mappings.write().unwrap();
            for (topic, mapping) in mappings {
                table.insert(topic.clone(), mapping.clone());
            }
        }
        if let Some(types) = value.get("topicMessageTypes").and_then(|v| v.as_object()) {
            let mut table = self.topic_message_types.write().unwrap();
            for (topic, message_type) in types {
                if let Some(message_type) = message_type.as_str() {
                    table.insert(topic.clone(), message_type.to_string());
                }
            }
        }
        if let Some(groups) = value.get("groupAttributes").and_then(|v| v.as_object()) {
            let mut table = self.group_attributes.write().unwrap();
            for (group, attributes) in groups {
                if let Some(attributes) = attributes.as_object() {
                    let parsed: HashMap<String, String> = attributes
                        .iter()
                        .filter_map(|(key, value)| {
                            value.as_str().map(|value| (key.clone(), value.to_string()))
                        })
                        .collect();
                    if !parsed.is_empty() {
                        table.insert(group.clone(), parsed);
                    }
                }
            }
        }
        if let Some(groups) = value.get("groups").and_then(|v| v.as_array()) {
            let mut extra = self.extra_groups.write().unwrap();
            for group in groups.iter().filter_map(|v| v.as_str()) {
                extra.insert(group.to_string());
            }
        }
    }

    /// Permission bits for a topic (defaults to read+write).
    pub fn topic_perm(&self, topic: &str) -> u8 {
        *self.topic_perms.read().unwrap().get(topic).unwrap_or(&6)
    }

    pub fn set_topic_message_type(&self, topic: &str, message_type: &str) {
        let normalized = message_type.trim().to_ascii_uppercase();
        if normalized.is_empty() {
            self.topic_message_types.write().unwrap().remove(topic);
        } else {
            self.topic_message_types
                .write()
                .unwrap()
                .insert(topic.to_string(), normalized);
        }
        self.persist_admin_meta();
    }

    /// 5.5.1 TopicConfig defaults to NORMAL; `MQ_DEFAULT_TOPIC_MESSAGE_TYPE`
    /// can opt into the historical MIXED default for compatibility.
    pub fn topic_message_type(&self, topic: &str) -> String {
        let default = default_topic_message_type();
        self.topic_message_types
            .read()
            .unwrap()
            .get(topic)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }

    pub fn topic_accepts_message_type(&self, topic: &str, message_type: &str) -> bool {
        let default = default_topic_message_type();
        let types = self.topic_message_types.read().unwrap();
        let topic_type = types.get(topic).map(String::as_str).unwrap_or(default);
        if topic_type == "MIXED" {
            matches!(message_type, "NORMAL" | "FIFO" | "DELAY" | "TRANSACTION")
        } else {
            topic_type.eq_ignore_ascii_case(message_type)
        }
    }

    pub fn is_priority_topic(&self, topic: &str) -> bool {
        self.topic_message_types
            .read()
            .unwrap()
            .get(topic)
            .is_some_and(|kind| kind == "PRIORITY")
    }

    /// Override the permission bits for a topic.
    pub fn set_topic_perm(&self, topic: &str, perm: u8) {
        let snapshot = {
            let mut perms = self.topic_perms.write().unwrap();
            perms.insert(topic.to_string(), perm);
            perms.clone()
        };
        self.persist_topic_perms(&snapshot);
    }

    /// Per-topic 5.5.1 `(readQueueNums, writeQueueNums)`.
    pub fn topic_queue_nums(&self, topic: &str) -> (i32, i32) {
        self.topic_queue_nums
            .read()
            .unwrap()
            .get(topic)
            .copied()
            .unwrap_or((self.base_queue_nums, self.base_queue_nums))
    }

    /// Persist per-topic queue counts and grow the physical queue pool when
    /// needed. Extra physical queues stay hidden from `queues_of` routes.
    pub fn set_topic_queue_nums(&self, topic: &str, read_queue_nums: i32, write_queue_nums: i32) {
        let read = read_queue_nums.clamp(1, 1024);
        let write = write_queue_nums.clamp(1, 1024);
        let snapshot = {
            let mut table = self.topic_queue_nums.write().unwrap();
            table.insert(topic.to_string(), (read, write));
            table.clone()
        };
        self.grow_physical_queues(read.max(write));
        self.persist_topic_queue_nums(&snapshot);
    }

    fn grow_physical_queues(&self, wanted: i32) {
        let current = self.physical_queue_nums.load(Ordering::Relaxed);
        if wanted <= current {
            return;
        }
        self.physical_queue_nums.store(wanted, Ordering::Relaxed);
        for topic in self.topics.read().unwrap().values() {
            let mut state = topic.write().unwrap();
            state.queues.resize_with(wanted as usize, || {
                RwLock::new(QueueState::default())
            });
        }
    }

    pub(super) fn topic_queue_nums_path(&self) -> Option<std::path::PathBuf> {
        if self.root.as_os_str().is_empty() {
            None
        } else {
            Some(self.root.join("topic_queue_nums.json"))
        }
    }

    pub(super) fn persist_topic_queue_nums(&self, table: &HashMap<String, (i32, i32)>) {
        let Some(path) = self.topic_queue_nums_path() else {
            return;
        };
        if let Ok(bytes) = serde_json::to_vec(table) {
            let _ = std::fs::write(path, bytes);
        }
    }

    /// Restore per-topic queue counts before `load_admin_meta` creates topics.
    pub(super) fn load_topic_queue_nums(&self) {
        let Some(path) = self.topic_queue_nums_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(path) else {
            return;
        };
        let Ok(table) = serde_json::from_slice::<HashMap<String, (i32, i32)>>(&bytes) else {
            return;
        };
        let mut max_queues = self.base_queue_nums;
        let normalized: HashMap<String, (i32, i32)> = table
            .into_iter()
            .map(|(topic, (read, write))| {
                let read = read.clamp(1, 1024);
                let write = write.clamp(1, 1024);
                max_queues = max_queues.max(read).max(write);
                (topic, (read, write))
            })
            .collect();
        self.topic_queue_nums
            .write()
            .unwrap()
            .extend(normalized);
        self.grow_physical_queues(max_queues);
    }

    pub(super) fn topic_perms_path(&self) -> Option<std::path::PathBuf> {
        if self.root.as_os_str().is_empty() {
            None
        } else {
            Some(self.root.join("topic_perms.json"))
        }
    }

    pub(super) fn persist_topic_perms(&self, perms: &HashMap<String, u8>) {
        let Some(path) = self.topic_perms_path() else {
            return;
        };
        if let Ok(bytes) = serde_json::to_vec(perms) {
            let _ = std::fs::write(path, bytes);
        }
    }

    /// Restore per-topic permissions written by [`Self::set_topic_perm`].
    pub(super) fn load_topic_perms(&self) {
        let Some(path) = self.topic_perms_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(path) else {
            return;
        };
        let Ok(perms) = serde_json::from_slice::<HashMap<String, u8>>(&bytes) else {
            return;
        };
        self.topic_perms.write().unwrap().extend(perms);
    }

    pub fn create_topic(&self, topic: &str) {
        let fresh = Arc::new(RwLock::new(self.empty_topic_state(self.queue_nums() as usize)));
        let mut topics = self.topics.write().unwrap();
        if topics.contains_key(topic) {
            return;
        }
        topics.insert(topic.to_string(), fresh);
        self.topics_generation.fetch_add(1, Ordering::Relaxed);
        drop(topics);
        self.persist_admin_meta();
    }

    pub fn delete_topic(&self, topic: &str) {
        self.topic_perms.write().unwrap().remove(topic);
        let queue_snapshot = {
            let mut table = self.topic_queue_nums.write().unwrap();
            table.remove(topic);
            table.clone()
        };
        self.persist_topic_queue_nums(&queue_snapshot);
        self.topic_message_types.write().unwrap().remove(topic);
        self.topics.write().unwrap().remove(topic);
        self.topics_generation.fetch_add(1, Ordering::Relaxed);
        self.message_indexes
            .by_id
            .retain(|_, (t, _, _)| t != topic);
        for dedup in &self.dedup {
            dedup.lock().retain(|t, _| t != topic);
        }
        self.offsets
            .write()
            .unwrap()
            .retain(|key, _| key.topic != topic);
        self.cq.write().unwrap().remove(topic);
        if let Some(root) = &self.cq_root {
            let topic_dir = root.join("cq").join(topic.replace(['/', '\\', ':'], "_"));
            let _ = std::fs::remove_dir_all(topic_dir);
        }
        self.persist_admin_meta();
    }

    /// Every (group, topic, sub, expression) subscription record.
    pub fn subscriptions(&self) -> Vec<(String, String, String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .iter()
            .map(|((group, topic), (sub, expr))| {
                (group.clone(), topic.clone(), sub.clone(), expr.clone())
            })
            .collect()
    }

    /// Consumer groups with a registered subscription for `topic`.
    pub fn groups_subscribed_to(&self, topic: &str) -> Vec<String> {
        let mut groups: Vec<String> = self
            .subscriptions()
            .into_iter()
            .filter(|(_, known, _, _)| known == topic)
            .map(|(group, _, _, _)| group)
            .collect();
        groups.sort();
        groups.dedup();
        groups
    }

    pub fn subscriptions_for_group(&self, group: &str) -> Vec<(String, String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .iter()
            .filter(|((g, _), _)| g == group)
            .map(|((_, topic), (sub, expr))| (topic.clone(), sub.clone(), expr.clone()))
            .collect()
    }

    pub fn update_offset(&self, group: &str, topic: &str, queue_id: i32, offset: i64) {
        let offset = offset.max(0);
        self.offsets.write().unwrap().insert(
            OffsetKey {
                group: group.to_string(),
                topic: topic.to_string(),
                queue_id,
            },
            offset,
        );
        if let Some(log) = &self.offset_log {
            if let Ok(payload) =
                serde_json::to_vec(&(group.to_string(), topic.to_string(), queue_id, offset))
            {
                let mut log = log.lock().unwrap();
                let _ = log.append(&payload);
            }
        }
    }
}

/// 5.5.1 auto-created topic default is NORMAL. `MQ_DEFAULT_TOPIC_MESSAGE_TYPE`
/// allows deployments/tests to opt into the historical MIXED default.
fn default_topic_message_type() -> &'static str {
    static DEFAULT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    DEFAULT
        .get_or_init(|| {
            let value = std::env::var("MQ_DEFAULT_TOPIC_MESSAGE_TYPE")
                .unwrap_or_else(|_| "NORMAL".to_string())
                .trim()
                .to_ascii_uppercase();
            if matches!(
                value.as_str(),
                "NORMAL" | "FIFO" | "DELAY" | "TRANSACTION" | "LITE" | "PRIORITY" | "MIXED"
            ) {
                value
            } else {
                "NORMAL".to_string()
            }
        })
        .as_str()
}
