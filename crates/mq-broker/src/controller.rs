//! Minimal Controller state file: master + sync state set + epoch.
//!
//! This is intentionally small and file-based. It is not the DLedger
//! Controller RPC protocol.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ControllerState {
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub master: String,
    #[serde(default)]
    pub sync_state_set: Vec<String>,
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
        std::fs::write(&temp, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(temp, path)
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
}
