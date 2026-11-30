//! File-backed Controller state used by the NameServer admin API.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ControllerState {
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub master: String,
    #[serde(default)]
    pub sync_state_set: Vec<String>,
    #[serde(default)]
    pub heartbeats: HashMap<String, i64>,
    #[serde(default)]
    pub fenced: bool,
    #[serde(default)]
    pub next_broker_id: u64,
    #[serde(default)]
    pub broker_ids: HashMap<String, u64>,
    #[serde(default)]
    pub leaders: HashMap<String, bool>,
}

impl ControllerState {
    pub fn load(path: &Path) -> Self {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default()
    }

    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temp = PathBuf::from(format!("{}.tmp", path.display()));
        {
            use std::io::Write;
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(&serde_json::to_vec_pretty(self)?)?;
            file.sync_all()?;
        }
        std::fs::rename(temp, path)?;
        if let Some(parent) = path.parent() {
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
        Ok(())
    }

    pub fn heartbeat(&mut self, addr: &str, now_ms: i64) {
        self.heartbeat_with_leader(addr, now_ms, false);
    }

    pub fn heartbeat_with_leader(&mut self, addr: &str, now_ms: i64, leader: bool) {
        if !self.sync_state_set.iter().any(|item| item == addr) {
            self.sync_state_set.push(addr.to_string());
        }
        self.heartbeats.insert(addr.to_string(), now_ms);
        self.leaders.insert(addr.to_string(), leader);
    }

    pub fn alive(&self, now_ms: i64, ttl_ms: i64) -> Vec<String> {
        self.sync_state_set
            .iter()
            .filter(|addr| {
                self.heartbeats
                    .get(*addr)
                    .is_some_and(|seen| now_ms.saturating_sub(*seen) <= ttl_ms)
            })
            .cloned()
            .collect()
    }

    pub fn elect(&mut self, now_ms: i64, ttl_ms: i64) -> Option<String> {
        let alive = self.alive(now_ms, ttl_ms);
        if alive.is_empty() {
            return None;
        }
        let chosen = alive
            .iter()
            .find(|addr| self.leaders.get(*addr).copied().unwrap_or(false))
            .cloned()
            .or_else(|| {
                if alive.iter().any(|addr| addr == &self.master) {
                    Some(self.master.clone())
                } else {
                    alive.first().cloned()
                }
            })?;
        if self.master != chosen {
            self.master = chosen.clone();
            self.epoch = self.epoch.saturating_add(1);
        }
        Some(chosen)
    }

    pub fn quorum(&self) -> usize {
        (self.sync_state_set.len() / 2) + 1
    }

    /// Next unused broker id (DLedger controller `getNextBrokerId` shape).
    pub fn next_broker_id(&self) -> u64 {
        self.next_broker_id
    }

    /// Apply a broker id; the id is idempotent for the same address.
    pub fn apply_broker_id(&mut self, broker_id: u64, addr: &str) -> Result<(), String> {
        if let Some(existing) = self.broker_ids.get(addr) {
            if *existing != broker_id {
                return Err(format!(
                    "broker {addr} already has id {existing}, cannot apply {broker_id}"
                ));
            }
            return Ok(());
        }
        if self
            .broker_ids
            .iter()
            .any(|(known, id)| *id == broker_id && known != addr)
        {
            return Err(format!("broker id {broker_id} already in use"));
        }
        self.broker_ids.insert(addr.to_string(), broker_id);
        self.heartbeat(addr, mq_common::now_ms());
        self.next_broker_id = self.next_broker_id.max(broker_id.saturating_add(1));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_elect_and_failover() {
        let mut state = ControllerState::default();
        state.heartbeat("a", 1_000);
        state.heartbeat("b", 1_000);
        assert_eq!(state.elect(1_500, 1_000).as_deref(), Some("a"));
        state.heartbeat("b", 3_000);
        assert_eq!(state.elect(3_500, 1_000).as_deref(), Some("b"));
        assert_eq!(state.master, "b");
        assert_eq!(state.quorum(), 2);
        assert!(state.elect(10_000, 1_000).is_none());
        state.fenced = true;
        assert!(state.fenced);
    }

    #[test]
    fn broker_ids_are_unique_and_advance_next() {
        let mut state = ControllerState::default();
        assert_eq!(state.next_broker_id(), 0);
        state.apply_broker_id(0, "a").unwrap();
        assert_eq!(state.next_broker_id(), 1);
        state.apply_broker_id(0, "a").unwrap();
        state.apply_broker_id(1, "b").unwrap();
        assert_eq!(state.next_broker_id(), 2);
        assert!(state.apply_broker_id(1, "c").is_err());
        assert!(state.apply_broker_id(9, "a").is_err());
    }

    #[test]
    fn elect_prefers_raft_leader() {
        let mut state = ControllerState::default();
        state.heartbeat_with_leader("a", 1_000, false);
        state.heartbeat_with_leader("b", 1_000, true);
        assert_eq!(state.elect(1_500, 1_000).as_deref(), Some("b"));
        state.heartbeat_with_leader("b", 2_000, false);
        assert_eq!(state.elect(2_500, 1_000).as_deref(), Some("b"));
    }
}
