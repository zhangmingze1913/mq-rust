//! Nameserver routing table.
//! NameServer 路由表。
//!
//! Brokers register through REGISTER_BROKER (which doubles as the 30s heartbeat)
//! and are removed with UNREGISTER_BROKER; GET_ROUTEINFO_BY_TOPIC answers from
//! this table. In Raft mode only the leader registers, so a replica cannot appear
//! as an independent broker and duplicate consumption cannot happen.
//! Broker 通过 REGISTER_BROKER 注册（同时作为 30s 心跳），通过 UNREGISTER_BROKER
//! 注销；GET_ROUTEINFO_BY_TOPIC 从该表返回路由。Raft 模式下仅 leader 注册，
//! 副本不会作为独立 broker 暴露，从而避免重复消费。
//!
//! Brokers register through the Remoting protocol (`REGISTER_BROKER`, which in
//! RocketMQ doubles as the 30s heartbeat), can be removed with
//! `UNREGISTER_BROKER`, and `GET_ROUTEINFO_BY_TOPIC` answers from this table.
//! When no broker has registered yet the server falls back to the single static
//! broker configured on the command line, which keeps the native/demo setup
//! working.
//!
//! Registry shape mirrors RocketMQ `RouteInfoManager`: brokers are keyed by
//! `(cluster, brokerName, brokerId)`, so a master (`brokerId=0`) and its slave
//! (`brokerId=1`) merge into one `BrokerData` with `brokerAddrs = {"0":..,"1":..}`.

use mq_common::{MqError, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;

pub mod controller;
pub mod server;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerRoute {
    pub cluster: String,
    pub broker_name: String,
    pub broker_id: u64,
    pub addr: String,
    /// Topics the broker reported in its registration body. Empty means "not
    /// reported" (older broker / pre-topic registration), which keeps route
    /// lookups permissive.
    pub topics: Vec<String>,
    /// Queue count reported per topic (`TopicConfig.readQueueNums`); falls back
    /// to the namesrv-wide `queues` when absent.
    pub topic_queue_nums: HashMap<String, i32>,
    /// Broker-wide `defaultTopicQueueNums` reported at registration; used for
    /// topics that have no explicit TopicConfig entry (auto-created topics).
    pub default_queue_nums: Option<i32>,
    /// Wall-clock milliseconds of the last register/heartbeat.
    pub last_seen_ms: i64,
}

#[derive(Default, Debug)]
pub struct RouteTable {
    brokers: RwLock<HashMap<String, BrokerRoute>>,
    topic_routes: RwLock<HashMap<String, mq_protocol::route::TopicRouteData>>,
}

fn key(cluster: &str, broker_name: &str, broker_id: u64) -> String {
    format!("{cluster}/{broker_name}/{broker_id}")
}

impl RouteTable {
    pub fn register(&self, route: BrokerRoute) -> Result<()> {
        if route.addr.is_empty() {
            return Err(MqError::Invalid("broker address is empty".into()));
        }
        if route.broker_name.is_empty() {
            return Err(MqError::Invalid("broker name is empty".into()));
        }
        let key = key(&route.cluster, &route.broker_name, route.broker_id);
        self.brokers.write().unwrap().insert(key, route);
        Ok(())
    }

    pub fn unregister(&self, cluster: &str, broker_name: &str, broker_id: u64) {
        self.brokers
            .write()
            .unwrap()
            .remove(&key(cluster, broker_name, broker_id));
    }

    /// Refresh `last_seen_ms` when the broker re-registers (heartbeat).
    pub fn heartbeat(&self, cluster: &str, broker_name: &str, broker_id: u64) -> bool {
        let mut brokers = self.brokers.write().unwrap();
        match brokers.get_mut(&key(cluster, broker_name, broker_id)) {
            Some(route) => {
                route.last_seen_ms = mq_common::now_ms();
                true
            }
            None => false,
        }
    }

    /// Drop brokers that have not re-registered within `ttl_ms`.
    pub fn prune_stale(&self, ttl_ms: i64) -> usize {
        if ttl_ms <= 0 {
            return 0;
        }
        let now = mq_common::now_ms();
        let mut brokers = self.brokers.write().unwrap();
        let before = brokers.len();
        brokers.retain(|_, route| now.saturating_sub(route.last_seen_ms) <= ttl_ms);
        before - brokers.len()
    }

    pub fn list(&self) -> Vec<BrokerRoute> {
        self.brokers.read().unwrap().values().cloned().collect()
    }

    /// REGISTER_TOPIC_IN_NAMESRV: full TopicRouteData registered for one topic.
    pub fn set_topic_route(&self, topic: &str, route: mq_protocol::route::TopicRouteData) {
        self.topic_routes
            .write()
            .unwrap()
            .insert(topic.to_string(), route);
    }

    pub fn topic_route(&self, topic: &str) -> Option<mq_protocol::route::TopicRouteData> {
        self.topic_routes.read().unwrap().get(topic).cloned()
    }

    pub fn remove_topic_route(&self, topic: &str) {
        self.topic_routes.write().unwrap().remove(topic);
    }

    /// Update the topic list (and per-topic queue counts) a broker reported.
    pub fn set_topics(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: u64,
        topics: Vec<String>,
    ) {
        let queue_nums = std::collections::HashMap::new();
        self.set_topics_with_queue_nums(cluster, broker_name, broker_id, topics, queue_nums);
    }

    /// Update the topic list and the queue count reported for each topic.
    pub fn set_topics_with_queue_nums(
        &self,
        cluster: &str,
        broker_name: &str,
        broker_id: u64,
        topics: Vec<String>,
        topic_queue_nums: HashMap<String, i32>,
    ) {
        let mut brokers = self.brokers.write().unwrap();
        if let Some(route) = brokers.get_mut(&key(cluster, broker_name, broker_id)) {
            route.topics = topics;
            route.topic_queue_nums = topic_queue_nums;
            route.last_seen_ms = mq_common::now_ms();
        }
    }

    /// Brokers that reported `topic`. Brokers that reported no topics are not
    /// counted as owners.
    pub fn brokers_for_topic(&self, topic: &str) -> Vec<BrokerRoute> {
        self.brokers
            .read()
            .unwrap()
            .values()
            .filter(|route| route.topics.iter().any(|candidate| candidate == topic))
            .cloned()
            .collect()
    }

    /// True when at least one broker reported a topic list (so filtering is
    /// meaningful); false for legacy/empty registrations.
    pub fn has_topic_reports(&self) -> bool {
        self.brokers
            .read()
            .unwrap()
            .values()
            .any(|route| !route.topics.is_empty())
    }

    pub fn len(&self) -> usize {
        self.brokers.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Broker groups keyed by `(cluster, brokerName)` with broker-id → address.
    pub fn groups(&self) -> BTreeMap<(String, String), BTreeMap<u64, String>> {
        let mut groups: BTreeMap<(String, String), BTreeMap<u64, String>> = BTreeMap::new();
        for route in self.brokers.read().unwrap().values() {
            groups
                .entry((route.cluster.clone(), route.broker_name.clone()))
                .or_default()
                .insert(route.broker_id, route.addr.clone());
        }
        groups
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(name: &str, id: u64, addr: &str) -> BrokerRoute {
        BrokerRoute {
            default_queue_nums: None,
            cluster: "DefaultCluster".into(),
            broker_name: name.into(),
            broker_id: id,
            addr: addr.into(),
            topics: Vec::new(),
            topic_queue_nums: HashMap::new(),
            last_seen_ms: mq_common::now_ms(),
        }
    }

    #[test]
    fn topic_ownership_filters_brokers() {
        let t = RouteTable::default();
        t.register(route("broker-a", 0, "127.0.0.1:10911")).unwrap();
        t.register(route("broker-b", 0, "127.0.0.1:10921")).unwrap();
        assert!(!t.has_topic_reports());
        t.set_topics("DefaultCluster", "broker-a", 0, vec!["orders".into()]);
        t.set_topics("DefaultCluster", "broker-b", 0, vec!["payments".into()]);
        assert!(t.has_topic_reports());
        let owners = t.brokers_for_topic("orders");
        assert_eq!(owners.len(), 1);
        assert_eq!(owners[0].broker_name, "broker-a");
        assert!(t.brokers_for_topic("missing").is_empty());
    }

    #[test]
    fn register_and_remove() {
        let t = RouteTable::default();
        t.register(route("broker-a", 0, "127.0.0.1:10911")).unwrap();
        assert_eq!(t.list().len(), 1);
        t.unregister("DefaultCluster", "broker-a", 0);
        assert!(t.list().is_empty());
    }

    #[test]
    fn master_and_slave_share_one_group() {
        let t = RouteTable::default();
        t.register(route("broker-a", 0, "127.0.0.1:10911")).unwrap();
        t.register(route("broker-a", 1, "127.0.0.1:10912")).unwrap();
        t.register(route("broker-b", 0, "127.0.0.1:10921")).unwrap();
        let groups = t.groups();
        assert_eq!(groups.len(), 2);
        let a = &groups[&("DefaultCluster".to_string(), "broker-a".to_string())];
        assert_eq!(a.len(), 2);
        assert_eq!(a[&0], "127.0.0.1:10911");
        assert_eq!(a[&1], "127.0.0.1:10912");
    }

    #[test]
    fn heartbeat_and_stale_pruning() {
        let t = RouteTable::default();
        t.register(route("broker-a", 0, "127.0.0.1:10911")).unwrap();
        assert!(t.heartbeat("DefaultCluster", "broker-a", 0));
        assert!(!t.heartbeat("DefaultCluster", "missing", 0));
        // ttl=0 disables pruning.
        assert_eq!(t.prune_stale(0), 0);
        assert_eq!(t.len(), 1);
    }

    #[test]
    fn empty_address_is_rejected() {
        let t = RouteTable::default();
        assert!(t.register(route("broker-a", 0, "")).is_err());
    }
}
