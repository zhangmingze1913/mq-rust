//! Subscription, consumer and producer registries.

use super::*;

impl BrokerStore {
    pub fn register_subscription(
        &self,
        group: &str,
        topic: &str,
        sub_string: &str,
        expression_type: &str,
    ) {
        self.subscriptions.write().unwrap().insert(
            (group.to_string(), topic.to_string()),
            (sub_string.to_string(), expression_type.to_string()),
        );
    }

    pub fn subscription(&self, group: &str, topic: &str) -> Option<(String, String)> {
        self.subscriptions
            .read()
            .unwrap()
            .get(&(group.to_string(), topic.to_string()))
            .cloned()
    }

    /// Remove the subscription of `group` on `topic`; returns the removed
    /// filter expression when one existed.
    pub fn remove_subscription(&self, group: &str, topic: &str) -> Option<(String, String)> {
        self.subscriptions
            .write()
            .unwrap()
            .remove(&(group.to_string(), topic.to_string()))
    }

    /// Apply a lite push-consumer subscription action, mirroring upstream
    /// `LiteSubscriptionAction` (PARTIAL_ADD/REMOVE, COMPLETE_ADD/REMOVE).
    /// Returns the number of lite topics now bound.
    pub fn sync_lite_subscription(
        &self,
        group: &str,
        bind_topic: &str,
        action: &str,
        lite_topics: &[String],
    ) -> usize {
        let key = (group.to_string(), bind_topic.to_string());
        let mut subs = self.lite_subscriptions.write().unwrap();
        let entry = subs.entry(key).or_default();
        match action {
            "PARTIAL_ADD" => entry.extend(lite_topics.iter().cloned()),
            "PARTIAL_REMOVE" => {
                for topic in lite_topics {
                    entry.remove(topic);
                }
            }
            "COMPLETE_ADD" => {
                entry.clear();
                entry.extend(lite_topics.iter().cloned());
            }
            "COMPLETE_REMOVE" => entry.clear(),
            _ => {}
        }
        let len = entry.len();
        if len == 0 {
            subs.retain(|(existing_group, existing_topic), set| {
                !(existing_group == group && existing_topic == bind_topic && set.is_empty())
            });
        }
        len
    }

    pub fn lite_subscriptions(&self, group: &str, bind_topic: &str) -> Vec<String> {
        self.lite_subscriptions
            .read()
            .unwrap()
            .get(&(group.to_string(), bind_topic.to_string()))
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Union of lite topics across every bind topic for a group.
    pub fn lite_group_topics(&self, group: &str) -> Vec<String> {
        let subs = self.lite_subscriptions.read().unwrap();
        let mut topics = std::collections::BTreeSet::new();
        for ((existing_group, _), set) in subs.iter() {
            if existing_group == group {
                topics.extend(set.iter().cloned());
            }
        }
        topics.into_iter().collect()
    }

    /// Groups subscribed to a lite topic (across bind topics).
    pub fn lite_topic_groups(&self, lite_topic: &str) -> Vec<String> {
        let subs = self.lite_subscriptions.read().unwrap();
        let mut groups = std::collections::BTreeSet::new();
        for ((group, _), set) in subs.iter() {
            if set.contains(lite_topic) {
                groups.insert(group.clone());
            }
        }
        groups.into_iter().collect()
    }

    /// All groups with their union of subscribed lite topics.
    pub fn all_lite_subscriptions(&self) -> Vec<(String, Vec<String>)> {
        let subs = self.lite_subscriptions.read().unwrap();
        let mut groups: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            std::collections::BTreeMap::new();
        for ((group, _), set) in subs.iter() {
            groups
                .entry(group.clone())
                .or_default()
                .extend(set.iter().cloned());
        }
        groups
            .into_iter()
            .map(|(group, topics)| (group, topics.into_iter().collect()))
            .collect()
    }

    /// Number of active `(group, bindTopic, liteTopic)` references.
    pub fn lite_subscription_count(&self) -> usize {
        self.lite_subscriptions
            .read()
            .unwrap()
            .values()
            .map(|set| set.len())
            .sum()
    }

    pub fn register_consumer_model(&self, group: &str, model: &str) {
        if !group.is_empty() && !model.is_empty() {
            self.consumer_models
                .write()
                .unwrap()
                .insert(group.to_string(), model.to_string());
        }
    }

    pub fn is_broadcast_consumer(&self, group: &str) -> bool {
        self.consumer_models
            .read()
            .unwrap()
            .get(group)
            .map(|model| model.eq_ignore_ascii_case("BROADCASTING"))
            .unwrap_or(false)
    }

    pub fn register_consumer(&self, group: &str, client_id: &str) {
        self.consumers
            .write()
            .unwrap()
            .entry(group.to_string())
            .or_default()
            .insert(client_id.to_string(), Instant::now());
    }

    pub fn register_consumer_addr(&self, group: &str, client_id: &str, addr: &str) {
        self.register_consumer(group, client_id);
        if !addr.is_empty() {
            self.consumer_addrs
                .write()
                .unwrap()
                .insert(client_id.to_string(), addr.to_string());
        }
    }

    pub fn consumer_addr(&self, client_id: &str) -> String {
        self.consumer_addrs
            .read()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:0".to_string())
    }

    pub fn register_producer(&self, group: &str, client_id: &str, addr: &str) {
        self.producers
            .write()
            .unwrap()
            .entry(group.to_string())
            .or_default()
            .insert(client_id.to_string(), Instant::now());
        if !addr.is_empty() {
            self.producer_addrs
                .write()
                .unwrap()
                .insert(client_id.to_string(), addr.to_string());
        }
    }

    /// 4.9.8 `GET_ALL_PRODUCER_INFO`: (group, clientId, address, lastSeenMs).
    pub fn producer_table(&self) -> Vec<(String, String, String, i64)> {
        let now = mq_common::now_ms();
        let producers = self.producers.read().unwrap();
        let addrs = self.producer_addrs.read().unwrap();
        let mut out = Vec::new();
        for (group, clients) in producers.iter() {
            for (client_id, seen) in clients.iter() {
                let elapsed = seen.elapsed().as_millis() as i64;
                out.push((
                    group.clone(),
                    client_id.clone(),
                    addrs.get(client_id).cloned().unwrap_or_default(),
                    now - elapsed,
                ));
            }
        }
        out
    }

    pub fn producer_clients(&self, group: &str) -> Vec<String> {
        self.producers
            .read()
            .unwrap()
            .get(group)
            .map(|ids| ids.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn producer_addr(&self, client_id: &str) -> String {
        self.producer_addrs
            .read()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_else(|| "127.0.0.1:0".to_string())
    }

    pub fn unregister_client(&self, client_id: &str) {
        let mut groups = self.consumers.write().unwrap();
        for ids in groups.values_mut() {
            ids.remove(client_id);
        }
        groups.retain(|_, ids| !ids.is_empty());
        self.consumer_addrs.write().unwrap().remove(client_id);
        let mut producers = self.producers.write().unwrap();
        for ids in producers.values_mut() {
            ids.remove(client_id);
        }
        producers.retain(|_, ids| !ids.is_empty());
        self.producer_addrs.write().unwrap().remove(client_id);
    }

    pub fn consumer_ids(&self, group: &str) -> Vec<String> {
        let now = Instant::now();
        self.consumers
            .read()
            .unwrap()
            .get(group)
            .map(|ids| {
                ids.iter()
                    .filter(|(_, seen)| now.duration_since(**seen) < Duration::from_secs(60))
                    .map(|(id, _)| id.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub async fn wait_for_message(&self) {
        self.notify.notified().await;
    }

    /// Notification future created before the caller checks for data, so an
    /// append that lands between the check and the await is not missed.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }
}
