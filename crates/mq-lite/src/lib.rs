//! LiteTopic / LMQ foundation for RocketMQ 5.x.
//! RocketMQ 5.x 的 LiteTopic / LMQ 基础模块。
//!
//! 5.x lets one physical topic host many lightweight topics: each lite topic is
//! addressed as `%LMQ%<name>` on queue 0, and a lite consumer group binds to a
//! parent topic and subscribes to a bounded set of lite names. This crate models
//! the naming and the subscription registry; broker storage and event dispatch
//! land in later steps.
//! 5.x 允许一个物理 topic 承载大量轻量 topic：每个 lite topic 以 `%LMQ%<name>`
//! 表示、固定 queue 0；lite 消费组绑定父 topic 并订阅有上限的 lite 名称集合。
//! 本 crate 提供命名与订阅注册表；broker 存储与事件分发在后续步骤完成。

pub mod combine;
pub mod events;
pub use events::{LiteEvent, LiteEventBus};

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

pub const LMQ_PREFIX: &str = "%LMQ%";
pub const LITE_TOPIC_LMQ_PREFIX: &str = "%LMQ%$";
pub const LMQ_QUEUE_ID: i32 = 0;

/// Errors raised by the lite subscription registry.
/// 轻量订阅注册表错误。
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LiteError {
    #[error("lite topic name must not be empty")]
    EmptyName,
    #[error("lite topic quota exceeded for group {group}: {limit}")]
    QuotaExceeded { group: String, limit: usize },
}

/// Encode a lite topic name as the LMQ topic seen by the broker.
/// 将 lite topic 名称编码为 broker 侧的 LMQ topic。
pub fn encode_lmq_topic(lite_topic: &str) -> String {
    format!("{LMQ_PREFIX}{lite_topic}")
}

/// True when `topic` is an LMQ topic.
/// `topic` 是否为 LMQ topic。
pub fn is_lmq_topic(topic: &str) -> bool {
    topic.starts_with(LMQ_PREFIX)
}

/// Extract the lite topic name from an LMQ topic.
/// 从 LMQ topic 提取 lite topic 名称。
pub fn lite_topic_name(topic: &str) -> Option<&str> {
    topic
        .strip_prefix(LMQ_PREFIX)
        .filter(|name| !name.is_empty())
}

/// 5.5.1 `LiteUtil.toLmqName`: `%LMQ%$<parentTopic>$<liteTopic>`.
pub fn encode_lite_lmq_topic(parent_topic: &str, lite_topic: &str) -> String {
    format!("{LITE_TOPIC_LMQ_PREFIX}{parent_topic}${lite_topic}")
}

/// True when `topic` is a 5.5.1 LiteTopic queue (`%LMQ%$...$...`).
pub fn is_lite_lmq_topic(topic: &str) -> bool {
    topic.starts_with(LITE_TOPIC_LMQ_PREFIX)
}

/// Split `%LMQ%$<parent>$<lite>` into (parent, lite).
pub fn split_lite_lmq_topic(topic: &str) -> Option<(&str, &str)> {
    let rest = topic.strip_prefix(LITE_TOPIC_LMQ_PREFIX)?;
    let (parent, lite) = rest.split_once('$')?;
    if parent.is_empty() || lite.is_empty() || lite.contains('$') {
        return None;
    }
    Some((parent, lite))
}

/// Lite consumer-group metadata mirrored from 5.5.1 `SubscriptionGroupConfig`.
/// 对应 5.5.1 `SubscriptionGroupConfig` 的 lite 消费组元数据。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiteGroupConfig {
    pub bind_topic: Option<String>,
    pub exclusive: bool,
    pub wildcard: bool,
    pub reset_offset_on_unsubscribe: bool,
    pub max_client_event_count: Option<i32>,
}

impl LiteGroupConfig {
    /// A group is a lite group when it binds to a parent topic.
    /// 绑定父 topic 的消费组即为 lite 消费组。
    pub fn is_lite_group(&self) -> bool {
        self.bind_topic.is_some()
    }
}

/// In-memory lite subscription registry with a per-group quota.
/// 带每组配额的内存轻量订阅注册表。
pub struct LiteSubscriptionRegistry {
    quota: usize,
    subscriptions: Mutex<HashMap<String, BTreeSet<String>>>,
}

impl LiteSubscriptionRegistry {
    /// `quota` is the maximum number of lite topics one group may subscribe to.
    /// `quota` 为单个消费组可订阅的 lite topic 上限。
    pub fn new(quota: usize) -> Self {
        Self {
            quota,
            subscriptions: Mutex::new(HashMap::new()),
        }
    }

    /// Subscribe a group to `lite_topic`; returns true when newly added.
    /// 订阅成功返回 true（已存在返回 false），超过配额返回错误。
    pub fn subscribe(&self, group: &str, lite_topic: &str) -> Result<bool, LiteError> {
        if lite_topic.is_empty() {
            return Err(LiteError::EmptyName);
        }
        let mut subscriptions = self.subscriptions.lock().expect("lite subscription lock");
        let topics = subscriptions.entry(group.to_string()).or_default();
        if topics.contains(lite_topic) {
            return Ok(false);
        }
        if topics.len() >= self.quota {
            return Err(LiteError::QuotaExceeded {
                group: group.to_string(),
                limit: self.quota,
            });
        }
        topics.insert(lite_topic.to_string());
        Ok(true)
    }

    /// Remove one subscription, returning whether it existed.
    /// 取消一个订阅，返回是否存在。
    pub fn unsubscribe(&self, group: &str, lite_topic: &str) -> bool {
        let mut subscriptions = self.subscriptions.lock().expect("lite subscription lock");
        subscriptions
            .get_mut(group)
            .is_some_and(|topics| topics.remove(lite_topic))
    }

    /// Remove every subscription of a group, returning how many were removed.
    /// 取消该组全部订阅，返回移除数量。
    pub fn unsubscribe_all(&self, group: &str) -> usize {
        self.subscriptions
            .lock()
            .expect("lite subscription lock")
            .remove(group)
            .map_or(0, |topics| topics.len())
    }

    pub fn is_subscribed(&self, group: &str, lite_topic: &str) -> bool {
        self.subscriptions
            .lock()
            .expect("lite subscription lock")
            .get(group)
            .is_some_and(|topics| topics.contains(lite_topic))
    }

    /// Subscribed lite topics of a group, sorted.
    /// 某组已订阅的 lite topic（有序）。
    pub fn subscriptions(&self, group: &str) -> Vec<String> {
        self.subscriptions
            .lock()
            .expect("lite subscription lock")
            .get(group)
            .map(|topics| topics.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Snapshot of every group's subscriptions, sorted by group.
    /// 所有消费组订阅的快照（按组排序）。
    pub fn all_subscriptions(&self) -> Vec<(String, Vec<String>)> {
        let subscriptions = self.subscriptions.lock().expect("lite subscription lock");
        let mut groups: Vec<(String, Vec<String>)> = subscriptions
            .iter()
            .map(|(group, topics)| (group.clone(), topics.iter().cloned().collect()))
            .collect();
        groups.sort_by(|left, right| left.0.cmp(&right.0));
        groups
    }

    pub fn len(&self) -> usize {
        self.subscriptions
            .lock()
            .expect("lite subscription lock")
            .values()
            .map(BTreeSet::len)
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::{encode_lmq_topic, is_lmq_topic, lite_topic_name, LiteSubscriptionRegistry};

    #[test]
    fn lmq_topic_naming_roundtrips() {
        let encoded = encode_lmq_topic("orders-eu");
        assert_eq!(encoded, "%LMQ%orders-eu");
        assert!(is_lmq_topic(&encoded));
        assert_eq!(lite_topic_name(&encoded), Some("orders-eu"));
        assert!(!is_lmq_topic("orders"));
        assert_eq!(lite_topic_name("%LMQ%"), None);
    }

    #[test]
    fn subscribe_is_idempotent_and_quota_bounded() {
        let registry = LiteSubscriptionRegistry::new(2);
        assert!(registry.subscribe("g", "a").unwrap());
        assert!(!registry.subscribe("g", "a").unwrap());
        assert!(registry.subscribe("g", "b").unwrap());
        assert!(registry.subscribe("g", "c").is_err());
        assert_eq!(registry.subscriptions("g"), vec!["a", "b"]);
        assert_eq!(registry.len(), 2);
        assert!(registry.unsubscribe("g", "a"));
        assert!(!registry.unsubscribe("g", "a"));
        assert!(registry.subscribe("g", "c").unwrap());
    }

    #[test]
    fn all_subscriptions_snapshot_is_sorted() {
        let registry = LiteSubscriptionRegistry::new(10);
        registry.subscribe("g2", "b").unwrap();
        registry.subscribe("g1", "a").unwrap();
        assert_eq!(
            registry.all_subscriptions(),
            vec![
                ("g1".to_string(), vec!["a".to_string()]),
                ("g2".to_string(), vec!["b".to_string()]),
            ]
        );
    }

    #[test]
    fn unsubscribe_all_clears_group_only() {
        let registry = LiteSubscriptionRegistry::new(10);
        registry.subscribe("g1", "a").unwrap();
        registry.subscribe("g1", "b").unwrap();
        registry.subscribe("g2", "a").unwrap();
        assert_eq!(registry.unsubscribe_all("g1"), 2);
        assert!(!registry.is_subscribed("g1", "a"));
        assert!(registry.is_subscribed("g2", "a"));
        assert_eq!(registry.len(), 1);
    }
}
