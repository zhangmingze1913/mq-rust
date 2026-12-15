//! JSON service facade over the controller state machine.
//! controller 状态机的 JSON 服务门面。
//!
//! This is transport-agnostic on purpose: the same request/response mapping can be
//! served over HTTP or the Remoting controller protocol later. The broker's admin
//! endpoints still use their file-based state; wiring them to this service is a
//! separate step.
//! 本模块刻意与传输解耦：同一套请求/响应映射后续可用于 HTTP 或 Remoting controller
//! 协议。broker 管理端点仍使用文件式状态；接入本服务是后续步骤。

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::peer::RaftPeer;
use crate::raft::{LogEntry, RaftNode};
use crate::{BrokerIdentity, ControllerSnapshot, ControllerState, ReplicaState};

/// Durable service image: controller state plus the Raft log/hard state.
/// 持久化服务镜像：controller 状态 + Raft 日志/硬状态。
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ServiceSnapshot {
    controller: ControllerSnapshot,
    raft: RaftNode,
    #[serde(default)]
    config: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    dledger_term: u64,
    #[serde(default)]
    dledger_voted: Option<String>,
}

/// Request handler over one ControllerState.
/// 基于单个 ControllerState 的请求处理器。
#[derive(Debug)]
pub struct ControllerService {
    state: ControllerState,
    path: Option<PathBuf>,
    raft: RaftNode,
    last_activity: Instant,
    config: std::collections::BTreeMap<String, String>,
    dledger_term: u64,
    dledger_voted: Option<String>,
    leader_lease_until_ms: std::sync::atomic::AtomicU64,
}

impl Default for ControllerService {
    fn default() -> Self {
        Self {
            state: ControllerState::default(),
            path: None,
            raft: RaftNode::default(),
            last_activity: Instant::now(),
            config: std::collections::BTreeMap::new(),
            dledger_term: 0,
            dledger_voted: None,
            leader_lease_until_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

impl ControllerService {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a service that also exposes the Raft peer routes under /raft/*.
    /// 构建带 /raft/* 对等路由的服务。
    pub fn with_raft(id: &str) -> Self {
        Self {
            state: ControllerState::default(),
            path: None,
            raft: RaftNode::new(id),
            last_activity: Instant::now(),
            config: std::collections::BTreeMap::new(),
            dledger_term: 0,
            dledger_voted: None,
            leader_lease_until_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn raft(&self) -> &RaftNode {
        &self.raft
    }

    pub fn raft_mut(&mut self) -> &mut RaftNode {
        &mut self.raft
    }

    /// Campaign over the given peer HTTP endpoints. Votes from reachable peers
    /// plus the self vote decide whether this node becomes leader.
    /// 通过给定 peer 端点竞选；可达 peer 票 + 自投决定是否成为 leader。
    pub fn campaign(&mut self, peers: &[String], cluster_size: usize) -> bool {
        let (term, candidate, last_index, last_term) = self.raft.start_election();
        let mut votes = 1usize;
        let mut max_term = term;
        for peer in peers {
            if let Ok((peer_term, granted)) =
                RaftPeer::new(peer).request_vote(term, &candidate, last_index, last_term)
            {
                max_term = max_term.max(peer_term);
                if granted {
                    votes += 1;
                }
            }
        }
        if max_term > self.raft.term {
            self.raft.term = max_term;
            self.raft.role = crate::raft::Role::Follower;
            self.raft.voted_for = None;
        }
        let won = self.raft.become_leader(cluster_size, votes);
        self.persist();
        won
    }

    /// Load the controller state from `path` (if it exists) and persist every
    /// future mutation there. 从 `path` 载入状态，并在后续变更时持久化。
    pub fn persistent(path: impl AsRef<Path>) -> Self {
        let path = path.as_ref().to_path_buf();
        let bytes = std::fs::read(&path).ok();
        let snapshot = bytes
            .as_deref()
            .and_then(|bytes| serde_json::from_slice::<ServiceSnapshot>(bytes).ok());
        let (state, raft, config, dledger_term, dledger_voted) = match snapshot {
            Some(snapshot) => (
                ControllerState::restore(snapshot.controller),
                snapshot.raft,
                snapshot.config,
                snapshot.dledger_term,
                snapshot.dledger_voted,
            ),
            None => {
                let state = bytes
                    .as_deref()
                    .and_then(|bytes| serde_json::from_slice::<ControllerSnapshot>(bytes).ok())
                    .map(ControllerState::restore)
                    .unwrap_or_default();
                (
                    state,
                    RaftNode::new(""),
                    std::collections::BTreeMap::new(),
                    0,
                    None,
                )
            }
        };
        Self {
            state,
            path: Some(path),
            raft,
            last_activity: Instant::now(),
            config,
            dledger_term,
            dledger_voted,
            leader_lease_until_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Persistent service that also restores the Raft log. 同时恢复 Raft 日志。
    pub fn persistent_with_raft(path: impl AsRef<Path>, id: &str) -> Self {
        let mut service = Self::persistent(path);
        if service.raft.id.is_empty() {
            service.raft = RaftNode::new(id);
        }
        service
    }

    /// Leader replication step: send the full log to every peer, then advance
    /// the commit index on a majority and push the new commit to the peers.
    /// leader 复制步骤：推送完整日志，按多数派推进 commit 并再次下发。
    pub fn replicate(&mut self, peers: &[String], cluster_size: usize) -> u64 {
        if self.raft.role != crate::raft::Role::Leader {
            return self.raft.commit;
        }
        let term = self.raft.term;
        let leader = self.raft.id.clone();
        let entries = serde_json::to_value(&self.raft.log).unwrap_or_default();
        let mut matches = Vec::new();
        for peer in peers {
            if let Ok((peer_term, success, match_index)) = crate::peer::RaftPeer::new(peer)
                .append_entries(term, &leader, 0, 0, entries.clone(), self.raft.commit)
            {
                if peer_term > self.raft.term {
                    self.raft.term = peer_term;
                    self.raft.role = crate::raft::Role::Follower;
                    self.raft.voted_for = None;
                    return self.raft.commit;
                }
                if success {
                    matches.push(match_index);
                }
            }
        }
        let committed = self.raft.advance_commit(&matches, cluster_size);
        self.persist();
        if committed > 0 {
            for peer in peers {
                let _ = crate::peer::RaftPeer::new(peer).append_entries(
                    self.raft.term,
                    &leader,
                    0,
                    0,
                    serde_json::json!([]),
                    committed,
                );
            }
        }
        committed
    }

    /// One election/heartbeat tick: leaders replicate; followers or candidates
    /// campaign once `election_timeout` has elapsed since the last activity.
    /// 一次选举/心跳 tick：leader 复制；follower/candidate 超时后竞选。
    pub fn tick(
        &mut self,
        peers: &[String],
        cluster_size: usize,
        election_timeout: Duration,
    ) -> bool {
        if self.raft.role == crate::raft::Role::Leader {
            self.replicate(peers, cluster_size);
            self.last_activity = Instant::now();
            return false;
        }
        if self.last_activity.elapsed() < election_timeout {
            return false;
        }
        self.last_activity = Instant::now();
        let won = self.campaign(peers, cluster_size);
        if won {
            self.replicate(peers, cluster_size);
        }
        self.persist();
        won
    }

    fn persist(&self) {
        let Some(path) = &self.path else {
            return;
        };
        let snapshot = ServiceSnapshot {
            controller: self.state.snapshot(),
            raft: self.raft.clone(),
            config: self.config.clone(),
            dledger_term: self.dledger_term,
            dledger_voted: self.dledger_voted.clone(),
        };
        if let Ok(bytes) = serde_json::to_vec(&snapshot) {
            let _ = std::fs::write(path, bytes);
        }
    }

    /// Remove a broker's controller state and persist the result.
    pub fn clean_broker(&mut self, cluster: &str, broker_name: &str) -> bool {
        let removed = self.state.clean_broker_data(cluster, broker_name);
        self.persist();
        removed
    }

    /// Merge key/value pairs from a JSON object into the controller config.
    pub fn update_config(&mut self, body: &serde_json::Value) -> usize {
        let Some(map) = body.as_object() else {
            return 0;
        };
        for (key, value) in map {
            let text = value
                .as_str()
                .map(|value| value.to_string())
                .unwrap_or_else(|| value.to_string());
            self.config.insert(key.clone(), text);
        }
        map.len()
    }

    pub fn config(&self) -> &std::collections::BTreeMap<String, String> {
        &self.config
    }

    pub fn set_role(&mut self, cluster: &str, broker_name: &str, master: bool) -> bool {
        let changed = self
            .state
            .set_role(BrokerIdentity::new(cluster, broker_name), master);
        self.persist();
        changed
    }

    /// Renew the leader lease (auto-leader mode); the endpoint checks it on APPEND.
    pub fn renew_leader_lease(&self, until_ms: u64) {
        self.leader_lease_until_ms
            .store(until_ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// True when the lease is disabled or still valid at `now_ms`.
    pub fn leader_lease_valid(&self, now_ms: u64, enabled: bool) -> bool {
        !enabled
            || self
                .leader_lease_until_ms
                .load(std::sync::atomic::Ordering::Relaxed)
                >= now_ms
    }

    /// Current DLedger term used for vote decisions.
    pub fn dledger_term(&self) -> u64 {
        self.dledger_term
    }

    /// Set the cached DLedger term (candidate side after winning a vote).
    pub fn dledger_set_term(&mut self, term: u64) {
        if term > self.dledger_term {
            self.dledger_term = term;
            self.dledger_voted = None;
            self.persist();
        }
    }

    /// DLedger vote: grant once per term to one candidate, reject stale terms.
    pub fn dledger_vote(&mut self, term: u64, candidate: &str) -> bool {
        if term < self.dledger_term {
            return false;
        }
        if term > self.dledger_term {
            self.dledger_term = term;
            self.dledger_voted = None;
        }
        if self
            .dledger_voted
            .as_deref()
            .is_none_or(|voted| voted == candidate)
        {
            self.dledger_voted = Some(candidate.to_string());
            self.persist();
            true
        } else {
            false
        }
    }

    /// Persist the current state/raft/config snapshot now.
    pub fn persist_now(&mut self) {
        self.persist();
    }

    pub fn state_mut(&mut self) -> &mut ControllerState {
        &mut self.state
    }

    pub fn register_broker(&mut self, broker: BrokerIdentity) {
        self.state.register(broker);
        self.persist();
    }

    pub fn state(&self) -> &ControllerState {
        &self.state
    }

    /// Handle one JSON request. `method` is GET/POST; unknown routes are 404.
    /// 处理一个 JSON 请求；未知路由返回 404。
    pub fn handle(&mut self, method: &str, path: &str, body: &str) -> (u16, Value) {
        match (method, path) {
            ("POST", "/register") => match parse_broker(body) {
                Some(broker) => {
                    self.state.register(broker.clone());
                    self.persist();
                    (
                        200,
                        json!({
                            "registered": broker,
                            "leader": self.state.leader(),
                            "epoch": self.state.epoch(),
                        }),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/offline") => match parse_broker(body) {
                Some(broker) => {
                    let found = self.state.set_state(&broker, ReplicaState::Offline);
                    self.persist();
                    (
                        if found { 200 } else { 404 },
                        json!({"offline": broker, "found": found}),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/heartbeat") => match parse_broker(body) {
                Some(broker) => {
                    let known = self.state.heartbeat(&broker);
                    (
                        if known { 200 } else { 404 },
                        json!({"heartbeat": known, "broker": broker}),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/expire") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let timeout_ms = request
                    .get("timeout_ms")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let expired = self.state.expire_stale(Duration::from_millis(timeout_ms));
                self.persist();
                (
                    200,
                    json!({
                        "expired": expired,
                        "leader": self.state.leader(),
                        "epoch": self.state.epoch(),
                    }),
                )
            }
            ("POST", "/elect") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let Some(broker) = parse_broker(body) else {
                    return (400, json!({"error": "cluster and broker are required"}));
                };
                let epoch = request.get("epoch").and_then(|value| value.as_u64());
                let Some(epoch) = epoch else {
                    return (400, json!({"error": "epoch is required"}));
                };
                if self.state.elect(broker, epoch) {
                    self.persist();
                    (
                        200,
                        json!({"leader": self.state.leader(), "epoch": self.state.epoch()}),
                    )
                } else {
                    (
                        409,
                        json!({
                            "error": "election rejected",
                            "leader": self.state.leader(),
                            "epoch": self.state.epoch(),
                        }),
                    )
                }
            }
            ("POST", "/raft/vote") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let term = request.get("term").and_then(|value| value.as_u64());
                let candidate = request.get("candidate").and_then(|value| value.as_str());
                let last_index = request
                    .get("last_log_index")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let last_term = request
                    .get("last_log_term")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let (Some(term), Some(candidate)) = (term, candidate) else {
                    return (400, json!({"error": "term and candidate are required"}));
                };
                let (term, granted) = self
                    .raft
                    .request_vote(term, candidate, last_index, last_term);
                (200, json!({"term": term, "granted": granted}))
            }
            ("POST", "/raft/append") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let term = request.get("term").and_then(|value| value.as_u64());
                let leader = request.get("leader").and_then(|value| value.as_str());
                let prev_index = request
                    .get("prev_index")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let prev_term = request
                    .get("prev_term")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let leader_commit = request
                    .get("leader_commit")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let entries: Vec<LogEntry> = request
                    .get("entries")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok())
                    .unwrap_or_default();
                let (Some(term), Some(leader)) = (term, leader) else {
                    return (400, json!({"error": "term and leader are required"}));
                };
                let (term, success, match_index) = self.raft.append_entries(
                    term,
                    leader,
                    prev_index,
                    prev_term,
                    entries,
                    leader_commit,
                );
                (
                    200,
                    json!({"term": term, "success": success, "match_index": match_index}),
                )
            }
            ("GET", "/raft/status") => (
                200,
                json!({
                    "id": self.raft.id,
                    "term": self.raft.term,
                    "role": self.raft.role,
                    "commit": self.raft.commit,
                    "last_index": self.raft.last_index(),
                    "leader": self.raft.leader,
                    "voted_for": self.raft.voted_for,
                }),
            ),
            ("GET", "/leader") => (
                200,
                json!({
                    "leader": self.state.leader(),
                    "epoch": self.state.epoch(),
                    "online": self.state.online_replicas(),
                }),
            ),
            _ => (404, json!({"error": "not found"})),
        }
    }
}

fn parse_broker(body: &str) -> Option<BrokerIdentity> {
    let request: Value = serde_json::from_str(body).ok()?;
    let cluster = request.get("cluster")?.as_str()?;
    let broker = request.get("broker")?.as_str()?;
    if cluster.is_empty() || broker.is_empty() {
        return None;
    }
    Some(BrokerIdentity::new(cluster, broker))
}

#[cfg(test)]
mod tests {
    use super::ControllerService;
    use serde_json::json;

    #[test]
    fn register_elect_and_read_leader() {
        let mut service = ControllerService::new();
        let (status, body) = service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        assert_eq!(status, 200);
        assert_eq!(body["leader"], json!(null));

        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 1}).to_string(),
        );
        assert_eq!(status, 200);
        assert_eq!(body["epoch"], json!(1));

        let (status, body) = service.handle("GET", "/leader", "");
        assert_eq!(status, 200);
        assert_eq!(body["leader"]["broker_name"], json!("b1"));
        assert_eq!(body["online"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn persistent_state_survives_reload() {
        let path = std::env::temp_dir().join(format!(
            "mq-controller-state-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut service = ControllerService::persistent(&path);
            service.handle(
                "POST",
                "/register",
                &json!({"cluster": "c", "broker": "b1"}).to_string(),
            );
            service.handle(
                "POST",
                "/elect",
                &json!({"cluster": "c", "broker": "b1", "epoch": 7}).to_string(),
            );
        }
        let mut reloaded = ControllerService::persistent(&path);
        let (status, body) = reloaded.handle("GET", "/leader", "");
        assert_eq!(status, 200);
        assert_eq!(body["epoch"], json!(7));
        assert_eq!(body["leader"]["broker_name"], json!("b1"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn dledger_log_persists_through_snapshot() {
        let path = std::env::temp_dir().join(format!(
            "mq-controller-raft-log-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut service = ControllerService::persistent(&path);
            service.raft_mut().propose("entry");
            service.persist_now();
        }
        let reloaded = ControllerService::persistent(&path);
        assert_eq!(reloaded.raft().last_index(), 1);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn dledger_votes_persist_and_reject_stale_terms() {
        let path = std::env::temp_dir().join(format!(
            "mq-controller-vote-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut service = ControllerService::persistent(&path);
            assert!(service.dledger_vote(2, "b"));
            assert!(!service.dledger_vote(2, "c"));
            assert!(!service.dledger_vote(1, "c"));
        }
        let mut reloaded = ControllerService::persistent(&path);
        assert_eq!(reloaded.dledger_term(), 2);
        assert!(reloaded.dledger_vote(3, "c"));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn leader_lease_expires_and_can_be_disabled() {
        let service = ControllerService::new();
        assert!(service.leader_lease_valid(u64::MAX / 2, false));
        service.renew_leader_lease(1_000);
        assert!(service.leader_lease_valid(999, true));
        assert!(!service.leader_lease_valid(1_001, true));
    }

    #[test]
    fn raft_peer_routes_replicate_and_commit() {
        let mut leader = ControllerService::with_raft("n1");
        leader.raft_mut().term = 1;
        assert_eq!(leader.raft_mut().propose("a"), 1);
        assert_eq!(leader.raft_mut().propose("b"), 2);
        let entries = leader.raft().log.clone();

        let mut followers = [
            ControllerService::with_raft("n2"),
            ControllerService::with_raft("n3"),
        ];
        for follower in &mut followers {
            let body = json!({
                "term": 1,
                "leader": "n1",
                "prev_index": 0,
                "prev_term": 0,
                "entries": entries,
                "leader_commit": 0,
            });
            let (status, body) = follower.handle("POST", "/raft/append", &body.to_string());
            assert_eq!(status, 200);
            assert_eq!(body["success"], json!(true));
            assert_eq!(body["match_index"], json!(2));
        }

        assert_eq!(leader.raft_mut().advance_commit(&[2, 2], 3), 2);
        for follower in &mut followers {
            let body = json!({
                "term": 1,
                "leader": "n1",
                "prev_index": 0,
                "prev_term": 0,
                "entries": [],
                "leader_commit": 2,
            });
            let (status, _) = follower.handle("POST", "/raft/append", &body.to_string());
            assert_eq!(status, 200);
            assert_eq!(follower.raft().commit, 2);
            assert_eq!(follower.raft().committed().count(), 2);
        }
    }

    #[test]
    fn peer_client_votes_over_http() {
        use crate::serve;
        use std::sync::{Arc, Mutex};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let service = Arc::new(Mutex::new(ControllerService::with_raft("n2")));
        std::thread::spawn(move || {
            let _ = serve(listener, service);
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        let peer = crate::peer::RaftPeer::new(&addr.to_string());
        let (term, granted) = peer.request_vote(1, "n1", 0, 0).unwrap();
        assert_eq!((term, granted), (1, true));
        let status = peer.status().unwrap();
        assert_eq!(status["term"], json!(1));
        assert_eq!(status["voted_for"], json!("n1"));
    }

    #[test]
    fn campaign_wins_majority_over_http() {
        use crate::serve;
        use std::sync::{Arc, Mutex};
        let mut peers = Vec::new();
        for id in ["n2", "n3"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let service = Arc::new(Mutex::new(ControllerService::with_raft(id)));
            std::thread::spawn(move || {
                let _ = serve(listener, service);
            });
            peers.push(addr.to_string());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut leader = ControllerService::with_raft("n1");
        assert!(leader.campaign(&peers, 3));
        assert!(leader.raft().role == crate::raft::Role::Leader);
        assert_eq!(leader.raft().term, 1);
    }

    #[test]
    fn leader_replicates_log_and_commit_over_http() {
        use crate::serve;
        use std::sync::{Arc, Mutex};
        let mut peers = Vec::new();
        for id in ["n2", "n3"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let service = Arc::new(Mutex::new(ControllerService::with_raft(id)));
            std::thread::spawn(move || {
                let _ = serve(listener, service);
            });
            peers.push(addr.to_string());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut leader = ControllerService::with_raft("n1");
        assert!(leader.campaign(&peers, 3));
        assert_eq!(leader.raft_mut().propose("a"), 1);
        assert_eq!(leader.replicate(&peers, 3), 1);
        assert_eq!(leader.raft().commit, 1);
        for peer in &peers {
            let status = crate::peer::RaftPeer::new(peer).status().unwrap();
            assert_eq!(status["commit"], json!(1));
            assert_eq!(status["last_index"], json!(1));
        }
    }

    #[test]
    fn tick_elects_a_single_node_after_timeout() {
        let mut node = ControllerService::with_raft("n1");
        assert!(!node.tick(&[], 1, std::time::Duration::from_secs(60)));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(node.tick(&[], 1, std::time::Duration::from_millis(10)));
        assert_eq!(node.raft().role, crate::raft::Role::Leader);
        assert_eq!(node.raft().term, 1);
        // A leader tick replicates and stays leader.
        assert!(!node.tick(&[], 1, std::time::Duration::from_millis(1)));
        assert_eq!(node.raft().role, crate::raft::Role::Leader);
    }

    #[test]
    fn background_tick_elects_a_single_node() {
        use std::sync::{Arc, Mutex};
        let service = Arc::new(Mutex::new(ControllerService::with_raft("n1")));
        let _handle = crate::spawn_tick(
            Arc::clone(&service),
            Vec::new(),
            1,
            std::time::Duration::from_millis(10),
            std::time::Duration::from_millis(5),
        );
        std::thread::sleep(std::time::Duration::from_millis(80));
        let service = service.lock().unwrap();
        assert_eq!(service.raft().role, crate::raft::Role::Leader);
        assert_eq!(service.raft().term, 1);
    }

    #[test]
    fn raft_log_survives_reload() {
        let path = std::env::temp_dir().join(format!(
            "mq-controller-raft-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        {
            let mut service = ControllerService::persistent_with_raft(&path, "n1");
            assert!(service.campaign(&[], 1));
            assert_eq!(service.raft_mut().propose("a"), 1);
            assert_eq!(service.replicate(&[], 1), 1);
        }
        let service = ControllerService::persistent_with_raft(&path, "n1");
        assert_eq!(service.raft().id, "n1");
        assert_eq!(service.raft().term, 1);
        assert_eq!(service.raft().commit, 1);
        assert_eq!(service.raft().log.len(), 1);
        assert_eq!(service.raft().log[0].command, "a");
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn raft_vote_route_grants_once() {
        let mut service = ControllerService::with_raft("n1");
        let request =
            json!({"term": 2, "candidate": "n2", "last_log_index": 0, "last_log_term": 0});
        let (status, body) = service.handle("POST", "/raft/vote", &request.to_string());
        assert_eq!(status, 200);
        assert_eq!(body["granted"], json!(true));
        let other = json!({"term": 2, "candidate": "n3", "last_log_index": 0, "last_log_term": 0});
        let (_, body) = service.handle("POST", "/raft/vote", &other.to_string());
        assert_eq!(body["granted"], json!(false));
        let (_, status_body) = service.handle("GET", "/raft/status", "");
        assert_eq!(status_body["term"], json!(2));
    }

    #[test]
    fn stale_epoch_is_rejected() {
        let mut service = ControllerService::new();
        service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 5}).to_string(),
        );
        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 5}).to_string(),
        );
        assert_eq!(status, 409);
        assert_eq!(body["epoch"], json!(5));
    }

    #[test]
    fn offline_replica_cannot_be_elected() {
        let mut service = ControllerService::new();
        service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        let (status, _) = service.handle(
            "POST",
            "/offline",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        assert_eq!(status, 200);
        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 1}).to_string(),
        );
        assert_eq!(status, 409);
        assert_eq!(body["leader"], json!(null));
    }
}
