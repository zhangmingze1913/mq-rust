//! Minimal Controller state file: master + sync state set + epoch.
//!
//! This is intentionally small and file-based. It is not the DLedger
//! Controller RPC protocol.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BrokerIdentity {
    pub broker_id: u64,
    pub register_code: String,
}

impl BrokerIdentity {
    pub fn load(path: &Path) -> Option<Self> {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str::<Self>(&text).ok())
            .filter(|identity| !identity.register_code.is_empty())
    }

    pub fn new(broker_id: u64) -> Self {
        Self {
            broker_id,
            register_code: format!(
                "{:x}{:x}",
                mq_common::now_ms().unsigned_abs(),
                std::process::id()
            ),
        }
    }

    pub fn save(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let temp = path.with_extension("tmp");
        if let Ok(bytes) = serde_json::to_vec_pretty(self) {
            if std::fs::write(&temp, bytes).is_ok() {
                let _ = std::fs::rename(&temp, path);
            }
        }
    }

    pub fn temp_path(path: &Path) -> PathBuf {
        path.with_extension("temp")
    }

    /// Atomically promote `.broker.meta.temp` to `.broker.meta`.
    pub fn promote(temp: &Path, meta: &Path) -> bool {
        std::fs::rename(temp, meta).is_ok()
    }

    /// Load `<store>/.broker.meta`, or create it once with the fallback id.
    pub fn load_or_create(path: &Path, fallback_id: u64) -> Self {
        if let Some(identity) = Self::load(path) {
            return identity;
        }
        let identity = Self::new(fallback_id);
        identity.save(path);
        identity
    }
}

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

    pub fn register(&mut self, addr: &str) {
        if !addr.is_empty() && !self.sync_state_set.iter().any(|item| item == addr) {
            self.sync_state_set.push(addr.to_string());
        }
    }

    pub fn unregister(&mut self, addr: &str) {
        self.sync_state_set.retain(|item| item != addr);
    }

    /// Promote `addr` and bump the epoch.
    pub fn set_master(&mut self, addr: &str) {
        self.register(addr);
        self.master = addr.to_string();
        self.epoch = self.epoch.saturating_add(1);
    }

    pub fn heartbeat(&mut self, addr: &str, now_ms: i64) {
        self.register(addr);
        self.heartbeats.insert(addr.to_string(), now_ms);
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

    /// Elect a master from brokers alive within `ttl_ms`.
    pub fn elect(&mut self, now_ms: i64, ttl_ms: i64) -> Option<String> {
        let alive = self.alive(now_ms, ttl_ms);
        if alive.is_empty() {
            return None;
        }
        let chosen = if alive.iter().any(|addr| addr == &self.master) {
            self.master.clone()
        } else {
            alive[0].clone()
        };
        if self.master != chosen {
            self.set_master(&chosen);
        }
        Some(chosen)
    }

    pub fn quorum(&self) -> usize {
        (self.sync_state_set.len() / 2) + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "mq-rust-controller-{name}-{}-{}.json",
            std::process::id(),
            mq_common::now_ms()
        ))
    }

    #[test]
    fn state_roundtrip_and_epoch() {
        let path = temp_path("roundtrip");
        let mut state = ControllerState::default();
        state.register("a:10911");
        state.register("b:10911");
        assert_eq!(state.quorum(), 2);
        state.set_master("a:10911");
        assert_eq!(state.epoch, 1);
        assert_eq!(state.master, "a:10911");
        state.save(&path).unwrap();

        let mut loaded = ControllerState::load(&path);
        assert_eq!(loaded, state);
        loaded.unregister("b:10911");
        loaded.set_master("b:10911");
        assert_eq!(loaded.epoch, 2);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn missing_file_is_default() {
        let path = temp_path("missing");
        let state = ControllerState::load(&path);
        assert_eq!(state.epoch, 0);
        assert!(state.sync_state_set.is_empty());
    }

    #[test]
    fn elect_requires_alive_broker_and_fails_over() {
        let mut state = ControllerState::default();
        state.heartbeat("a:10911", 1_000);
        state.heartbeat("b:10911", 1_000);
        state.set_master("a:10911");
        assert_eq!(state.elect(1_500, 1_000).as_deref(), Some("a:10911"));
        state.heartbeat("b:10911", 3_000);
        assert_eq!(state.elect(3_500, 1_000).as_deref(), Some("b:10911"));
        assert_eq!(state.master, "b:10911");
        assert_eq!(state.elect(10_000, 1_000), None);
    }

    #[test]
    fn broker_identity_persists_id_and_code() {
        let path = temp_path("identity").with_extension("meta");
        let _ = std::fs::remove_file(&path);
        let first = BrokerIdentity::load_or_create(&path, 7);
        assert_eq!(first.broker_id, 7);
        assert!(!first.register_code.is_empty());
        let second = BrokerIdentity::load_or_create(&path, 99);
        assert_eq!(second, first);
        let temp = BrokerIdentity::temp_path(&path);
        second.save(&temp);
        assert!(BrokerIdentity::promote(&temp, &path));
        assert!(!temp.exists());
        assert_eq!(BrokerIdentity::load(&path), Some(second));
        let _ = std::fs::remove_file(path);
    }
}
