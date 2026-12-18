//! Subscription, consumer and producer registries.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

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

    /// Drop all subscribed topics of a group (used when the last gRPC
    /// consumer of the group terminates).
    pub fn clear_group_subscriptions(&self, group: &str) {
        self.subscriptions
            .write()
            .unwrap()
            .retain(|(existing_group, _), _| existing_group != group);
    }

    /// Replace the set of (group, topic) subscriptions declared by a gRPC
    /// client (Telemetry Settings). Topics no longer declared are removed when
    /// no other gRPC client owns them and no Remoting consumer remains.
    pub fn set_client_subscriptions(
        &self,
        client_id: &str,
        group: &str,
        entries: &[(String, String, String)],
    ) {
        let new_entries: HashMap<(String, String), (String, String)> = entries
            .iter()
            .map(|(topic, expression, expression_type)| {
                (
                    (group.to_string(), topic.clone()),
                    (expression.clone(), expression_type.clone()),
                )
            })
            .collect();
        let old = {
            let mut clients = self.client_subscriptions.write().unwrap();
            let keys: Vec<(String, String)> = new_entries.keys().cloned().collect();
            clients
                .insert((client_id.to_string(), group.to_string()), keys)
                .unwrap_or_default()
        };
        let mut owners = self.client_subscription_owners.write().unwrap();
        for key in old {
            if new_entries.contains_key(&key) {
                continue;
            }
            let empty = if let Some(set) = owners.get_mut(&key) {
                set.remove(client_id);
                set.is_empty()
            } else {
                false
            };
            if empty {
                owners.remove(&key);
                if self.consumer_ids(&key.0).is_empty() {
                    self.subscriptions.write().unwrap().remove(&key);
                }
            }
        }
        for (key, (expression, expression_type)) in &new_entries {
            owners
                .entry(key.clone())
                .or_default()
                .insert(client_id.to_string());
            self.register_subscription(&key.0, &key.1, expression, expression_type);
        }
    }

    /// Remove every subscription declared by a client (all groups).
    pub fn remove_client_subscriptions(&self, client_id: &str) {
        let old: Vec<(String, String)> = {
            let mut clients = self.client_subscriptions.write().unwrap();
            let keys: Vec<(String, String)> = clients
                .keys()
                .filter(|(existing_client, _)| existing_client == client_id)
                .cloned()
                .collect();
            let mut old = Vec::new();
            for key in keys {
                old.extend(clients.remove(&key).unwrap_or_default());
            }
            old
        };
        let mut owners = self.client_subscription_owners.write().unwrap();
        for key in old {
            let empty = if let Some(set) = owners.get_mut(&key) {
                set.remove(client_id);
                set.is_empty()
            } else {
                false
            };
            if empty {
                owners.remove(&key);
                if self.consumer_ids(&key.0).is_empty() {
                    self.subscriptions.write().unwrap().remove(&key);
                }
            }
        }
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

    /// Apply a lite subscription action for one client and maintain the
    /// group-level union. Mirrors 5.5.1 client2Subscription + liteTopic2Group:
    /// COMPLETE_REMOVE removes the whole client subscription, while a client's
    /// removal only drops the group-level lite topic when no other client in
    /// the same group/bind still subscribes to it.
    pub fn sync_lite_subscription_for_client(
        &self,
        client_id: &str,
        group: &str,
        bind_topic: &str,
        action: &str,
        lite_topics: &[String],
    ) -> usize {
        let client_key = if client_id.is_empty() {
            format!("__anon__:{group}:{bind_topic}")
        } else {
            client_id.to_string()
        };
        let mut clients = self.lite_client_subscriptions.write().unwrap();
        let mut subscriptions = self.lite_subscriptions.write().unwrap();
        let effective_group = clients
            .get(&client_key)
            .map(|(existing_group, _)| existing_group.clone())
            .unwrap_or_else(|| group.to_string());
        match action {
            "PARTIAL_ADD" => {
                let entry = clients
                    .entry(client_key.clone())
                    .or_insert_with(|| (effective_group.clone(), BTreeMap::new()));
                entry
                    .1
                    .entry(bind_topic.to_string())
                    .or_default()
                    .extend(lite_topics.iter().cloned());
            }
            "PARTIAL_REMOVE" => {
                if let Some((_, binds)) = clients.get_mut(&client_key) {
                    if let Some(set) = binds.get_mut(bind_topic) {
                        for topic in lite_topics {
                            set.remove(topic);
                        }
                        if set.is_empty() {
                            binds.remove(bind_topic);
                        }
                    }
                }
            }
            "COMPLETE_ADD" => {
                let entry = clients
                    .entry(client_key.clone())
                    .or_insert_with(|| (effective_group.clone(), BTreeMap::new()));
                entry.1.clear();
                entry
                    .1
                    .entry(bind_topic.to_string())
                    .or_default()
                    .extend(lite_topics.iter().cloned());
            }
            "COMPLETE_REMOVE" => {
                clients.remove(&client_key);
            }
            _ => {}
        }
        // Rebuild this group's bind -> lite union from per-client per-bind
        // ownership. This makes group/bind switches behave like 5.5.1 lmqName
        // sets (the client's group stays the first group, topics are tracked
        // under the requested bind topic) and makes COMPLETE_REMOVE clean every
        // bind without touching other clients.
        let mut group_binds: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (existing_group, binds) in clients.values() {
            if existing_group != &effective_group {
                continue;
            }
            for (bind, topics) in binds {
                group_binds
                    .entry(bind.clone())
                    .or_default()
                    .extend(topics.iter().cloned());
            }
        }
        subscriptions.retain(|(existing_group, _), _| existing_group != &effective_group);
        for (bind, topics) in group_binds {
            if !topics.is_empty() {
                subscriptions.insert((effective_group.clone(), bind), topics);
            }
        }
        clients
            .get(&client_key)
            .map(|(_, binds)| binds.values().map(|set| set.len()).sum())
            .unwrap_or(0)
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

    /// Number of active `(clientId, liteTopic)` references.
    pub fn lite_subscription_count(&self) -> usize {
        self.lite_client_subscriptions
            .read()
            .unwrap()
            .values()
            .map(|(_, binds)| binds.values().map(|set| set.len()).sum::<usize>())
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

    pub fn register_consumer_meta(&self, client_id: &str, language: &str, version: &str) {
        if !client_id.is_empty() {
            self.consumer_meta.write().unwrap().insert(
                client_id.to_string(),
                (language.to_string(), version.to_string()),
            );
        }
    }

    pub fn consumer_meta(&self, client_id: &str) -> (String, String) {
        self.consumer_meta
            .read()
            .unwrap()
            .get(client_id)
            .cloned()
            .unwrap_or_default()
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
        self.consumer_meta.write().unwrap().remove(client_id);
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
