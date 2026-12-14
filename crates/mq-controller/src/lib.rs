//! DLedger Controller semantics foundation for RocketMQ 5.x.
//! RocketMQ 5.x DLedger Controller 语义基础模块。
//!
//! 5.x moves broker leader election out of the broker into a controller quorum:
//! the controller tracks broker replicas, keeps a monotonic epoch and hands the
//! leader role to exactly one online replica. This crate models that state
//! machine; the Raft/network transport and broker registration protocol land in
//! later steps.
//! 5.x 将 broker 选主从 broker 内部移到 controller quorum：controller 维护副本、
//! 单调递增的 epoch，并把 leader 角色授予唯一在线副本。本 crate 建模该状态机；
//! Raft/网络传输与 broker 注册协议在后续步骤完成。

pub mod http;
pub mod peer;
pub mod raft;
pub mod remoting;
pub mod service;
pub use http::{serve, spawn_tick};
pub use service::ControllerService;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Stable identity of one broker replica.
/// 一个 broker 副本的稳定标识。
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BrokerIdentity {
    pub cluster: String,
    pub broker_name: String,
}

impl BrokerIdentity {
    pub fn new(cluster: &str, broker_name: &str) -> Self {
        Self {
            cluster: cluster.to_string(),
            broker_name: broker_name.to_string(),
        }
    }
}

/// Replica liveness as reported to the controller.
/// controller 视角的副本存活状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaState {
    Online,
    Offline,
}

/// Controller state machine: replicas, epoch and the elected leader.
/// controller 状态机：副本、epoch 与已选出的 leader。
#[derive(Debug, Default)]
pub struct ControllerState {
    replicas: BTreeMap<BrokerIdentity, ReplicaState>,
    last_seen: BTreeMap<BrokerIdentity, Instant>,
    leader: Option<BrokerIdentity>,
    epoch: u64,
    broker_ids: BTreeMap<BrokerIdentity, u64>,
    broker_epochs: BTreeMap<BrokerIdentity, u64>,
}

/// Serializable projection of the controller state (heartbeat timestamps are
/// volatile and intentionally not persisted). 可序列化的 controller 状态投影；
/// 心跳时间戳是易失的，不持久化。
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ControllerSnapshot {
    pub replicas: Vec<(BrokerIdentity, ReplicaState)>,
    pub leader: Option<BrokerIdentity>,
    pub epoch: u64,
    pub broker_ids: Vec<(BrokerIdentity, u64)>,
    pub broker_epochs: Vec<(BrokerIdentity, u64)>,
}

impl ControllerState {
    pub fn snapshot(&self) -> ControllerSnapshot {
        ControllerSnapshot {
            replicas: self
                .replicas
                .iter()
                .map(|(broker, state)| (broker.clone(), *state))
                .collect(),
            leader: self.leader.clone(),
            epoch: self.epoch,
            broker_ids: self
                .broker_ids
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
            broker_epochs: self
                .broker_epochs
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
        }
    }

    pub fn restore(snapshot: ControllerSnapshot) -> Self {
        let mut state = Self::new();
        for (broker, replica_state) in snapshot.replicas {
            state.replicas.insert(broker.clone(), replica_state);
            state.last_seen.insert(broker, Instant::now());
        }
        state.leader = snapshot.leader;
        state.epoch = snapshot.epoch;
        state.broker_ids = snapshot.broker_ids.into_iter().collect();
        state.broker_epochs = snapshot.broker_epochs.into_iter().collect();
        state
    }
}

impl ControllerState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register or refresh a replica; a new replica starts online.
    /// 注册或刷新副本；新副本默认为在线。
    pub fn register(&mut self, broker: BrokerIdentity) {
        self.replicas
            .entry(broker.clone())
            .or_insert(ReplicaState::Online);
        self.last_seen.insert(broker, Instant::now());
    }

    /// Refresh the liveness timestamp of a registered replica.
    /// 刷新已注册副本的存活时间。
    pub fn heartbeat(&mut self, broker: &BrokerIdentity) -> bool {
        if self.replicas.contains_key(broker) {
            self.last_seen.insert(broker.clone(), Instant::now());
            true
        } else {
            false
        }
    }

    /// Mark replicas whose last heartbeat is older than `timeout` offline. An
    /// offline leader is cleared so a new election can proceed.
    /// 将超过 `timeout` 未心跳的副本置为离线；离线 leader 会被清空以允许重新选举。
    pub fn expire_stale(&mut self, timeout: Duration) -> usize {
        let now = Instant::now();
        let stale: Vec<BrokerIdentity> = self
            .replicas
            .iter()
            .filter(|(broker, state)| {
                **state == ReplicaState::Online
                    && self
                        .last_seen
                        .get(*broker)
                        .is_some_and(|seen| now.duration_since(*seen) >= timeout)
            })
            .map(|(broker, _)| broker.clone())
            .collect();
        for broker in &stale {
            self.replicas.insert(broker.clone(), ReplicaState::Offline);
        }
        if self
            .leader
            .as_ref()
            .is_some_and(|leader| stale.contains(leader))
        {
            self.leader = None;
        }
        stale.len()
    }

    /// Mark a replica online/offline. Returns false for unknown replicas.
    /// 设置副本在线/离线；未知副本返回 false。
    pub fn set_state(&mut self, broker: &BrokerIdentity, state: ReplicaState) -> bool {
        let Some(current) = self.replicas.get_mut(broker) else {
            return false;
        };
        *current = state;
        true
    }

    /// Elect `broker` at `epoch`. The epoch must strictly increase, the replica
    /// must be registered and online. Returns false (state unchanged) otherwise.
    /// 在 `epoch` 选出 `broker`：epoch 必须严格递增，副本必须已注册且在线；
    /// 否则返回 false 且状态不变。
    pub fn elect(&mut self, broker: BrokerIdentity, epoch: u64) -> bool {
        if epoch <= self.epoch {
            return false;
        }
        match self.replicas.get(&broker) {
            Some(ReplicaState::Online) => {
                self.leader = Some(broker.clone());
                self.epoch = epoch;
                self.broker_epochs.insert(broker, epoch);
                true
            }
            _ => false,
        }
    }

    /// Per-broker epoch cache (broker -> epoch).
    pub fn broker_epochs(&self) -> &BTreeMap<BrokerIdentity, u64> {
        &self.broker_epochs
    }

    /// Next free broker id (max assigned + 1).
    pub fn next_broker_id(&self) -> u64 {
        self.broker_ids.values().max().map(|id| id + 1).unwrap_or(0)
    }

    /// Assign a broker id, keeping an existing assignment stable.
    pub fn apply_broker_id(&mut self, broker: BrokerIdentity, id: u64) -> u64 {
        *self.broker_ids.entry(broker).or_insert(id)
    }

    pub fn broker_id(&self, broker: &BrokerIdentity) -> Option<u64> {
        self.broker_ids.get(broker).copied()
    }

    /// Apply a role notification: master elects/keeps the broker, slave clears it.
    pub fn set_role(&mut self, broker: BrokerIdentity, master: bool) -> bool {
        if master {
            self.replicas.insert(broker.clone(), ReplicaState::Online);
            self.leader = Some(broker.clone());
            self.epoch = self.epoch.max(1);
            self.broker_epochs.insert(broker, self.epoch);
            true
        } else {
            let was_leader = self.leader.as_ref() == Some(&broker);
            if was_leader {
                self.leader = None;
            }
            was_leader
        }
    }

    /// Remove every trace of a broker (replicas, liveness, id, leader).
    pub fn clean_broker_data(&mut self, cluster: &str, broker_name: &str) -> bool {
        let target = BrokerIdentity::new(cluster, broker_name);
        let removed =
            self.replicas.remove(&target).is_some() | self.broker_ids.remove(&target).is_some();
        self.last_seen.remove(&target);
        self.broker_epochs.remove(&target);
        if self.leader.as_ref() == Some(&target) {
            self.leader = None;
        }
        removed
    }

    /// Replace the sync state set for a cluster: listed brokers Online, others
    /// Offline. Returns the resulting sync set names.
    pub fn alter_sync_state_set(&mut self, cluster: &str, names: &[String]) -> Vec<String> {
        let mut sync = Vec::new();
        for (broker, state) in self.replicas.iter_mut() {
            if broker.cluster != cluster {
                continue;
            }
            if names.iter().any(|name| name == &broker.broker_name) {
                *state = ReplicaState::Online;
                sync.push(broker.broker_name.clone());
            } else {
                *state = ReplicaState::Offline;
            }
        }
        sync.sort();
        sync
    }

    pub fn leader(&self) -> Option<&BrokerIdentity> {
        self.leader.as_ref()
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// True when `broker` is the current leader.
    /// `broker` 是否为当前 leader。
    pub fn is_leader(&self, broker: &BrokerIdentity) -> bool {
        self.leader.as_ref() == Some(broker)
    }

    /// Online replicas, sorted by identity.
    /// 在线副本（按标识排序）。
    pub fn online_replicas(&self) -> Vec<BrokerIdentity> {
        self.replicas
            .iter()
            .filter(|(_, state)| **state == ReplicaState::Online)
            .map(|(broker, _)| broker.clone())
            .collect()
    }

    pub fn replica_count(&self) -> usize {
        self.replicas.len()
    }
}

#[cfg(test)]
mod tests {
    use super::{BrokerIdentity, ControllerState, ReplicaState};

    fn broker(name: &str) -> BrokerIdentity {
        BrokerIdentity::new("cluster-a", name)
    }

    #[test]
    fn election_requires_newer_epoch_and_online_replica() {
        let mut state = ControllerState::new();
        state.register(broker("b1"));
        state.register(broker("b2"));

        assert!(state.elect(broker("b1"), 1));
        assert_eq!(state.epoch(), 1);
        assert_eq!(state.leader(), Some(&broker("b1")));

        // Same or older epoch is rejected and leaves the leader in place.
        assert!(!state.elect(broker("b2"), 1));
        assert!(state.is_leader(&broker("b1")));

        // Unknown / offline replicas cannot become leader.
        assert!(!state.elect(broker("unknown"), 2));
        state.set_state(&broker("b2"), ReplicaState::Offline);
        assert!(!state.elect(broker("b2"), 2));
        assert_eq!(state.epoch(), 1);
    }

    #[test]
    fn leader_can_move_at_a_new_epoch() {
        let mut state = ControllerState::new();
        state.register(broker("b1"));
        state.register(broker("b2"));
        assert!(state.elect(broker("b1"), 5));
        assert!(state.elect(broker("b2"), 6));
        assert!(state.is_leader(&broker("b2")));
        assert_eq!(state.epoch(), 6);
        assert_eq!(state.leader(), Some(&broker("b2")));
    }

    #[test]
    fn offline_replica_leaves_online_set() {
        let mut state = ControllerState::new();
        state.register(broker("b1"));
        state.register(broker("b2"));
        assert_eq!(state.online_replicas(), vec![broker("b1"), broker("b2")]);
        assert!(state.set_state(&broker("b1"), ReplicaState::Offline));
        assert_eq!(state.online_replicas(), vec![broker("b2")]);
        assert_eq!(state.replica_count(), 2);
        assert!(!state.set_state(&broker("unknown"), ReplicaState::Offline));
    }

    #[test]
    fn heartbeat_expires_stale_replicas_and_leader() {
        let mut state = ControllerState::new();
        let broker_id = broker("broker-a");
        state.register(broker_id.clone());
        assert!(state.heartbeat(&broker_id));
        assert!(!state.heartbeat(&broker("missing")));
        assert!(state.elect(broker_id.clone(), 1));
        assert_eq!(state.expire_stale(std::time::Duration::from_secs(3600)), 0);
        assert_eq!(state.expire_stale(std::time::Duration::ZERO), 1);
        assert!(state.leader().is_none());
        assert!(state.online_replicas().is_empty());
        assert!(state.heartbeat(&broker_id));
        assert!(state.leader().is_none());
        assert!(state.online_replicas().is_empty());
        assert!(state.heartbeat(&broker_id));
        assert!(state.leader().is_none());
    }
}
