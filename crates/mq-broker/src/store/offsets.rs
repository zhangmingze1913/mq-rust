//! Consumer offset registries and progress queries.

use super::*;

impl BrokerStore {
    /// Every stored consumer offset as (group, topic, queue_id, offset).
    pub fn all_consumer_offsets(&self) -> Vec<(String, String, i32, i64)> {
        self.offsets
            .read()
            .unwrap()
            .iter()
            .map(|(key, offset)| (key.group.clone(), key.topic.clone(), key.queue_id, *offset))
            .collect()
    }

    pub fn consumer_progress(&self, group: &str) -> Vec<(String, i32, i64, i64)> {
        let entries: Vec<(String, i32, i64)> = self
            .offsets
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.group == group)
            .map(|(k, offset)| (k.topic.clone(), k.queue_id, *offset))
            .collect();
        let topics: HashMap<String, Arc<RwLock<TopicState>>> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        entries
            .into_iter()
            .map(|(topic, queue_id, consumer_offset)| {
                let broker_offset = topics
                    .get(&topic)
                    .and_then(|t| {
                        t.read().unwrap().queues.get(queue_id as usize).map(|q| {
                            let q = q.read().unwrap();
                            q.base_offset + q.len
                        })
                    })
                    .unwrap_or(0);
                (topic, queue_id, consumer_offset, broker_offset)
            })
            .collect()
    }

    pub fn query_offset(&self, group: &str, topic: &str, queue_id: i32) -> i64 {
        self.try_query_offset(group, topic, queue_id).unwrap_or(0)
    }

    /// Consumer offset for `(group, topic, queue)`, or `None` when the group has
    /// never committed one. The Remoting `QUERY_CONSUMER_OFFSET` handler needs
    /// the distinction: RocketMQ answers `QUERY_NOT_FOUND (22)` so the client
    /// applies `CONSUME_FROM_LAST_OFFSET` instead of replaying from 0.
    pub fn try_query_offset(&self, group: &str, topic: &str, queue_id: i32) -> Option<i64> {
        self.offsets
            .read()
            .unwrap()
            .get(&OffsetKey {
                group: group.to_string(),
                topic: topic.to_string(),
                queue_id,
            })
            .copied()
    }

    /// Groups that have at least one committed offset (even without a
    /// registered subscription group yet).
    pub fn offset_groups(&self) -> Vec<String> {
        let offsets = self.offsets.read().unwrap();
        let mut groups: Vec<String> = offsets.keys().map(|key| key.group.clone()).collect();
        groups.sort();
        groups.dedup();
        groups
    }

    pub fn consumer_offsets(&self, group: &str) -> Vec<(String, i32, i64)> {
        self.offsets
            .read()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.group == group)
            .map(|(key, offset)| (key.topic.clone(), key.queue_id, *offset))
            .collect()
    }

    pub fn consumer_clients(&self, group: &str) -> Vec<String> {
        self.consumers
            .read()
            .unwrap()
            .get(group)
            .map(|clients| clients.keys().cloned().collect())
            .unwrap_or_default()
    }
}
