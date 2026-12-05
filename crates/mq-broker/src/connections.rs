//! Per-connection producer registry used for transaction check-back.
//!
//! A producer registers itself via HEART_BEAT; the broker keeps an unbounded
//! sender for its connection so it can push CHECK_TRANSACTION_STATE (code 39)
//! to the producer. Stale senders are harmless: `send` fails and is ignored.

use mq_protocol::RemotingCommand;
use std::collections::HashMap;
use std::sync::RwLock;
use tokio::sync::mpsc::UnboundedSender;

#[derive(Default)]
pub struct ProducerConnections {
    inner: RwLock<HashMap<String, Vec<UnboundedSender<RemotingCommand>>>>,
}

impl ProducerConnections {
    pub fn register(&self, group: &str, sender: UnboundedSender<RemotingCommand>) {
        let mut map = self.inner.write().unwrap();
        let list = map.entry(group.to_string()).or_default();
        if !list.iter().any(|s| s.same_channel(&sender)) {
            list.push(sender);
        }
    }

    /// Send to any live connection of `group`; returns false if none accepted.
    pub fn send(&self, group: &str, cmd: RemotingCommand) -> bool {
        let map = self.inner.read().unwrap();
        let Some(list) = map.get(group) else {
            return false;
        };
        for sender in list {
            if sender.send(cmd.clone()).is_ok() {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[test]
    fn registers_and_sends_to_group() {
        let reg = ProducerConnections::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        reg.register("g", tx);
        assert!(reg.send("g", RemotingCommand::request(39, 1)));
        assert!(rx.try_recv().is_ok());
        assert!(!reg.send("missing", RemotingCommand::request(39, 2)));
    }
}

/// Consumer connections used to push `NOTIFY_CONSUMER_IDS_CHANGED (40)` to the
/// other members of a consumer group when its client set changes.
#[derive(Default)]
pub struct ConsumerConnections {
    inner: RwLock<HashMap<(String, String), UnboundedSender<RemotingCommand>>>,
}

impl ConsumerConnections {
    /// Register `(group, clientId) -> sender`; returns true when the pair was
    /// not known before (i.e. the group's client set actually changed).
    pub fn register(
        &self,
        group: &str,
        client_id: &str,
        sender: UnboundedSender<RemotingCommand>,
    ) -> bool {
        let mut map = self.inner.write().unwrap();
        let key = (group.to_string(), client_id.to_string());
        let is_new = !map.contains_key(&key);
        map.insert(key, sender);
        is_new
    }

    /// Send `cmd` to the connection registered for `(group, client_id)`.
    pub fn send_to(&self, group: &str, client_id: &str, cmd: RemotingCommand) -> bool {
        let map = self.inner.read().unwrap();
        map.get(&(group.to_string(), client_id.to_string()))
            .map(|sender| sender.send(cmd.clone()).is_ok())
            .unwrap_or(false)
    }

    /// Send `cmd` to any live connection of `group` (used by the 307 proxy).
    pub fn send(&self, group: &str, cmd: RemotingCommand) -> bool {
        let map = self.inner.read().unwrap();
        for ((known_group, _), sender) in map.iter() {
            if known_group == group && sender.send(cmd.clone()).is_ok() {
                return true;
            }
        }
        false
    }

    /// Remove all entries of a client; returns the groups it belonged to.
    pub fn remove_client(&self, client_id: &str) -> Vec<String> {
        let mut map = self.inner.write().unwrap();
        let mut groups = Vec::new();
        map.retain(|(group, id), _| {
            if id == client_id {
                if !groups.contains(group) {
                    groups.push(group.clone());
                }
                false
            } else {
                true
            }
        });
        groups
    }

    /// Remove every entry whose sender matches `sender`; returns the removed
    /// `(group, clientId)` pairs (used when a connection closes without
    /// UNREGISTER_CLIENT).
    pub fn remove_sender(
        &self,
        sender: &UnboundedSender<RemotingCommand>,
    ) -> Vec<(String, String)> {
        let mut map = self.inner.write().unwrap();
        let removed: Vec<(String, String)> = map
            .iter()
            .filter(|(_, entry)| entry.same_channel(sender))
            .map(|(key, _)| key.clone())
            .collect();
        map.retain(|_, entry| !entry.same_channel(sender));
        removed
    }

    /// Senders of every other member of `group` (excluding `client_id`).
    pub fn others(&self, group: &str, client_id: &str) -> Vec<UnboundedSender<RemotingCommand>> {
        let map = self.inner.read().unwrap();
        map.iter()
            .filter(|((entry_group, entry_client), _)| {
                entry_group == group && entry_client != client_id
            })
            .map(|(_, sender)| sender.clone())
            .collect()
    }
}
