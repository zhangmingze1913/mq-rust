//! Minimal RocketMQ ACL policy file support.
//!
//! Schema (compatible subset):
//! {
//!   "accounts": [
//!     {"accessKey":"key","secretKey":"secret",
//!      "permissions":[{"topic":"MQ_*","perm":"WRITE"}]}
//!   ]
//! }

use serde::Deserialize;
use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr};

#[derive(Debug, Deserialize)]
pub struct AclFile {
    #[serde(default)]
    pub accounts: Vec<AclAccount>,
    /// 4.9.8 `globalWhiteRemoteAddresses`: peers that bypass ACL entirely.
    #[serde(default, rename = "globalWhiteRemoteAddresses")]
    pub global_white: Vec<String>,
}

#[derive(Debug, Default, Clone, Deserialize, serde::Serialize)]
pub struct AclAccount {
    #[serde(rename = "accessKey")]
    pub access_key: String,
    #[serde(rename = "secretKey")]
    pub secret_key: String,
    #[serde(default)]
    pub permissions: Vec<AclPermission>,
    #[serde(default, rename = "whiteRemoteAddress")]
    pub white_remote_address: Option<String>,
    /// 4.9.8 `admin: true` bypasses topic/group permission checks.
    #[serde(default)]
    pub admin: bool,
    /// 4.9.8 `defaultTopicPerm` fallback when no topic rule matches.
    #[serde(default, rename = "defaultTopicPerm")]
    pub default_topic_perm: Option<String>,
    /// 4.9.8 `defaultGroupPerm` fallback when no group rule matches.
    #[serde(default, rename = "defaultGroupPerm")]
    pub default_group_perm: Option<String>,
}

#[derive(Debug, Default, Clone, Deserialize, serde::Serialize)]
pub struct AclPermission {
    #[serde(default = "star")]
    pub topic: String,
    #[serde(default = "star")]
    pub group: String,
    #[serde(default = "deny")]
    pub perm: String,
}

#[derive(Debug, Deserialize)]
struct PlainAclFile {
    #[serde(default, rename = "globalWhiteRemoteAddresses")]
    global_white: Vec<String>,
    #[serde(default)]
    accounts: Vec<PlainAclAccount>,
}

#[derive(Debug, Deserialize)]
struct PlainAclAccount {
    #[serde(rename = "accessKey")]
    access_key: String,
    #[serde(rename = "secretKey")]
    secret_key: String,
    #[serde(default, rename = "whiteRemoteAddress")]
    white_remote_address: Option<String>,
    #[serde(default)]
    admin: bool,
    #[serde(default, rename = "defaultTopicPerm")]
    default_topic_perm: Option<String>,
    #[serde(default, rename = "defaultGroupPerm")]
    default_group_perm: Option<String>,
    #[serde(default, rename = "topicPerms")]
    topic_perms: Vec<String>,
    #[serde(default, rename = "groupPerms")]
    group_perms: Vec<String>,
}

fn star() -> String {
    "*".to_string()
}

fn deny() -> String {
    "DENY".to_string()
}

#[derive(Debug, Default)]
pub struct AclPolicy {
    accounts: HashMap<String, AclAccount>,
    global_white: Vec<String>,
}

impl AclPolicy {
    /// Load the acl file and merge accounts persisted by runtime updates.
    pub fn load_with_runtime(path: &str, runtime: &std::path::Path) -> Result<Self, String> {
        let mut policy = Self::load(path)?;
        if let Ok(text) = std::fs::read_to_string(runtime) {
            match serde_json::from_str::<Vec<AclAccount>>(&text) {
                Ok(accounts) => policy.merge_accounts(accounts),
                Err(err) => {
                    tracing::warn!(path = %runtime.display(), %err, "cannot parse runtime acl")
                }
            }
        }
        Ok(policy)
    }

    pub fn load(path: &str) -> Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        if text.trim_start().starts_with('{') {
            let file: AclFile = serde_json::from_str(&text).map_err(|e| e.to_string())?;
            let mut accounts = HashMap::new();
            for account in file.accounts {
                accounts.insert(account.access_key.clone(), account);
            }
            return Ok(Self {
                accounts,
                global_white: file.global_white,
            });
        }
        Self::load_plain_acl(&text)
    }

    /// Parse the RocketMQ 4.9.8 `plain_acl.yml` layout:
    ///
    /// ```yaml
    /// globalWhiteRemoteAddresses:
    ///   - 10.10.10.*
    /// accounts:
    ///   - accessKey: rocketmq2
    ///     secretKey: 12345678
    ///     admin: false
    ///     defaultTopicPerm: DENY
    ///     defaultGroupPerm: SUB
    ///     topicPerms:
    ///       - topicA=WRITE
    ///     groupPerms:
    ///       - groupA=SUB
    /// ```
    fn load_plain_acl(text: &str) -> Result<Self, String> {
        let file: PlainAclFile = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
        let mut accounts = HashMap::new();
        for plain in file.accounts {
            let mut permissions = Vec::new();
            for entry in plain.topic_perms {
                let (topic, perm) = split_perm(&entry)?;
                permissions.push(AclPermission {
                    topic,
                    group: "*".to_string(),
                    perm,
                });
            }
            for entry in plain.group_perms {
                let (group, perm) = split_perm(&entry)?;
                permissions.push(AclPermission {
                    topic: "*".to_string(),
                    group,
                    perm,
                });
            }
            let account = AclAccount {
                access_key: plain.access_key.clone(),
                secret_key: plain.secret_key,
                permissions,
                white_remote_address: plain.white_remote_address,
                admin: plain.admin,
                default_topic_perm: plain.default_topic_perm,
                default_group_perm: plain.default_group_perm,
            };
            accounts.insert(plain.access_key, account);
        }
        Ok(Self {
            accounts,
            global_white: file.global_white,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.accounts.is_empty()
    }

    pub fn secret(&self, access_key: &str) -> Option<&str> {
        self.accounts
            .get(access_key)
            .map(|account| account.secret_key.as_str())
    }

    /// 4.9.8 `admin: true` accounts may run broker-management commands.
    /// Number of configured accounts (for the metrics gauge).
    pub fn account_count(&self) -> usize {
        self.accounts.len()
    }

    /// All accounts, for persisting runtime updates.
    pub fn runtime_snapshot(&self) -> Vec<AclAccount> {
        self.accounts.values().cloned().collect()
    }

    /// Merge accounts loaded from the runtime sidecar over the file contents.
    pub fn merge_accounts(&mut self, accounts: Vec<AclAccount>) {
        for account in accounts {
            self.accounts.insert(account.access_key.clone(), account);
        }
    }

    /// Add or replace an account at runtime (`UPDATE_AND_CREATE_ACL_CONFIG` 50).
    pub fn upsert_account(&mut self, access_key: &str, secret_key: &str, admin: bool) {
        let account = AclAccount {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            admin,
            ..AclAccount::default()
        };
        self.accounts.insert(access_key.to_string(), account);
    }

    /// Replace an account's permissions (5.5.1 Auth ACL create/update).
    /// 替换账户权限（5.5.1 Auth ACL 创建/更新）。
    pub fn set_permissions(&mut self, access_key: &str, permissions: Vec<AclPermission>) -> bool {
        let Some(account) = self.accounts.get_mut(access_key) else {
            return false;
        };
        account.permissions = permissions;
        true
    }

    /// Clear all permissions of an account (5.5.1 Auth ACL delete).
    /// 清空账户权限（5.5.1 Auth ACL 删除）。
    pub fn clear_permissions(&mut self, access_key: &str) -> bool {
        self.set_permissions(access_key, Vec::new())
    }

    /// Remove an account at runtime (`DELETE_ACL_CONFIG` 51).
    pub fn remove_account(&mut self, access_key: &str) -> bool {
        self.accounts.remove(access_key).is_some()
    }

    /// Read-only description for `GET_BROKER_CLUSTER_ACL_INFO(52)`.
    pub fn describe(&self) -> serde_json::Value {
        let accounts: Vec<serde_json::Value> = self
            .accounts
            .values()
            .map(|account| {
                serde_json::json!({
                    "accessKey": account.access_key,
                    "admin": account.admin,
                    "permissions": account.permissions.len(),
                })
            })
            .collect();
        serde_json::json!({
            "globalWhiteRemoteAddresses": self.global_white,
            "accounts": accounts,
        })
    }

    pub fn is_admin(&self, access_key: &str) -> bool {
        self.accounts
            .get(access_key)
            .map(|account| account.admin)
            .unwrap_or(false)
    }

    /// `action` is "READ" or "WRITE". DENY wins over any allow.
    pub fn allows(&self, access_key: &str, topic: &str, action: &str, peer: &str) -> bool {
        let Some(account) = self.accounts.get(access_key) else {
            return false;
        };
        if self.peer_globally_white(peer) || account.admin {
            return true;
        }
        if let Some(white) = &account.white_remote_address {
            if !ip_matches(white, peer) {
                return false;
            }
        }
        let mut allowed = false;
        for permission in &account.permissions {
            if !topic_matches(&permission.topic, topic) {
                continue;
            }
            let perm = permission.perm.to_ascii_uppercase();
            if perm == "DENY" {
                return false;
            }
            if perm == "ANY" || perm == "ALL" || perm == action {
                allowed = true;
            }
        }
        if !allowed {
            allowed = account
                .default_topic_perm
                .as_deref()
                .map(|perm| perm_allows(perm, action))
                .unwrap_or(false);
        }
        allowed
    }

    /// Group-scoped check (RocketMQ ACL group permissions).
    pub fn allows_group(
        &self,
        access_key: &str,
        topic: &str,
        group: &str,
        action: &str,
        peer: &str,
    ) -> bool {
        let Some(account) = self.accounts.get(access_key) else {
            return false;
        };
        if self.peer_globally_white(peer) || account.admin {
            return true;
        }
        if let Some(white) = &account.white_remote_address {
            if !ip_matches(white, peer) {
                return false;
            }
        }
        let mut allowed = false;
        for permission in &account.permissions {
            if !topic_matches(&permission.topic, topic) || !group_matches(&permission.group, group)
            {
                continue;
            }
            let perm = permission.perm.to_ascii_uppercase();
            if perm == "DENY" {
                return false;
            }
            if perm == "ANY" || perm == "ALL" || perm == action {
                allowed = true;
            }
        }
        if !allowed {
            allowed = account
                .default_group_perm
                .as_deref()
                .map(|perm| perm_allows(perm, action))
                .unwrap_or(false);
        }
        allowed
    }

    fn peer_globally_white(&self, peer: &str) -> bool {
        self.global_white
            .iter()
            .any(|pattern| ip_matches(pattern, peer))
    }
}

fn perm_allows(perm: &str, action: &str) -> bool {
    let perm = perm.to_ascii_uppercase();
    perm == "ANY" || perm == "ALL" || perm == action
}

fn split_perm(entry: &str) -> Result<(String, String), String> {
    let (name, perm) = entry
        .split_once('=')
        .ok_or_else(|| format!("ACL entry must be <name>=<permission>: {entry}"))?;
    Ok((name.trim().to_string(), perm.trim().to_string()))
}

fn group_matches(pattern: &str, group: &str) -> bool {
    topic_matches(pattern, group)
}

fn topic_matches(pattern: &str, topic: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return topic.starts_with(prefix);
    }
    pattern == topic
}

fn ip_matches(pattern: &str, peer: &str) -> bool {
    if pattern == "*" || pattern.is_empty() {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return peer.starts_with(prefix);
    }
    if let Some((network, bits)) = pattern.split_once('/') {
        let Ok(bits) = bits.parse::<u32>() else {
            return false;
        };
        if let (Ok(network), Ok(peer)) = (network.parse::<Ipv4Addr>(), peer.parse::<Ipv4Addr>()) {
            if bits > 32 {
                return false;
            }
            let mask = if bits == 0 {
                0
            } else {
                u32::MAX << (32 - bits)
            };
            return (u32::from(network) & mask) == (u32::from(peer) & mask);
        }
        if let (Ok(network), Ok(peer)) = (network.parse::<Ipv6Addr>(), peer.parse::<Ipv6Addr>()) {
            if bits > 128 {
                return false;
            }
            let mask = if bits == 0 {
                0
            } else {
                u128::MAX << (128 - bits)
            };
            return (u128::from(network) & mask) == (u128::from(peer) & mask);
        }
        return false;
    }
    pattern == peer
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> AclPolicy {
        let mut accounts = HashMap::new();
        accounts.insert(
            "key".to_string(),
            AclAccount {
                access_key: "key".into(),
                secret_key: "secret".into(),
                permissions: vec![
                    AclPermission {
                        topic: "MQ_*".into(),
                        group: "G_*".into(),
                        perm: "WRITE".into(),
                    },
                    AclPermission {
                        topic: "MQ_DENY".into(),
                        group: "*".into(),
                        perm: "DENY".into(),
                    },
                ],
                white_remote_address: Some("127.0.0.1".into()),
                ..Default::default()
            },
        );
        AclPolicy {
            accounts,
            global_white: Vec::new(),
        }
    }

    #[test]
    fn permission_matching() {
        let p = policy();
        assert_eq!(p.secret("key"), Some("secret"));
        assert!(p.allows("key", "MQ_ALLOW", "WRITE", "127.0.0.1"));
        assert!(!p.allows("key", "MQ_ALLOW", "READ", "127.0.0.1"));
        assert!(!p.allows("key", "MQ_DENY", "WRITE", "127.0.0.1"));
        assert!(!p.allows("unknown", "MQ_ALLOW", "WRITE", "127.0.0.1"));
        assert!(!p.allows("key", "MQ_ALLOW", "WRITE", "10.0.0.1"));
        assert!(p.allows_group("key", "MQ_ALLOW", "G_READ", "WRITE", "127.0.0.1"));
        assert!(!p.allows_group("key", "MQ_ALLOW", "OTHER", "WRITE", "127.0.0.1"));
        assert!(!p.allows_group("key", "MQ_ALLOW", "G_READ", "READ", "127.0.0.1"));
    }

    #[test]
    fn ip_cidr_matching() {
        assert!(ip_matches("127.0.0.0/8", "127.0.0.1"));
        assert!(ip_matches("10.0.0.0/8", "10.1.2.3"));
        assert!(!ip_matches("10.0.0.0/8", "11.0.0.1"));
        assert!(ip_matches("2001:db8::/32", "2001:db8::1"));
        assert!(!ip_matches("2001:db8::/32", "2001:db9::1"));
        assert!(!ip_matches("127.0.0.0/33", "127.0.0.1"));
    }

    fn temp_acl_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mq-acl-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn loads_plain_acl_yaml() {
        let dir = temp_acl_dir("plain");
        let path = dir.join("plain_acl.yml");
        std::fs::write(
            &path,
            r#"globalWhiteRemoteAddresses:
  - 10.10.10.*
accounts:
  - accessKey: rocketmq2
    secretKey: 12345678
    admin: false
    defaultTopicPerm: DENY
    defaultGroupPerm: SUB
    topicPerms:
      - topicA=WRITE
    groupPerms:
      - groupA=SUB
  - accessKey: admin-key
    secretKey: admin-secret
    admin: true
"#,
        )
        .unwrap();
        let policy = AclPolicy::load(path.to_str().unwrap()).expect("load plain acl");
        assert_eq!(policy.secret("rocketmq2"), Some("12345678"));
        assert!(policy.allows("rocketmq2", "topicA", "WRITE", "10.0.0.1"));
        assert!(!policy.allows("rocketmq2", "topicA", "READ", "10.0.0.1"));
        // defaultTopicPerm=DENY applies when no topic rule matches.
        assert!(!policy.allows("rocketmq2", "topicB", "READ", "10.0.0.1"));
        // globalWhiteRemoteAddresses bypasses the account rules.
        assert!(policy.allows("rocketmq2", "topicB", "READ", "10.10.10.5"));
        // admin accounts bypass permission checks.
        assert!(policy.allows("admin-key", "anything", "WRITE", "10.0.0.1"));
        assert!(policy.allows_group("rocketmq2", "topicA", "groupA", "SUB", "10.0.0.1"));
        assert!(policy.allows_group("rocketmq2", "topicA", "groupZ", "SUB", "10.0.0.1"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn still_loads_the_legacy_json_acl() {
        let dir = temp_acl_dir("json");
        let path = dir.join("acl.json");
        std::fs::write(
            &path,
            r#"{"accounts":[{"accessKey":"k","secretKey":"s","permissions":[{"topic":"T","perm":"WRITE"}]}]}"#,
        )
        .unwrap();
        let policy = AclPolicy::load(path.to_str().unwrap()).expect("load json acl");
        assert_eq!(policy.secret("k"), Some("s"));
        assert!(policy.allows("k", "T", "WRITE", "127.0.0.1"));
        assert!(!policy.allows("k", "other", "WRITE", "127.0.0.1"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
