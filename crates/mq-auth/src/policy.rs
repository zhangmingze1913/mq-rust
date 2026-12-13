//! JSON policy-file loading for ACL 2.0.
//! ACL 2.0 的 JSON 策略文件加载。
//!
//! Schema:
//! ```json
//! {"policies":[{"subject":"ak","entries":[
//!   {"resource":{"topic":"orders"},"actions":["Publish"],"effect":"Allow"}]}]}
//! ```
//! `resource` may use `topic`, `group`, `cluster` or `any`; actions are
//! Publish/Subscribe/Admin. The broker-side wiring is a separate step.
//! `resource` 可使用 `topic`/`group`/`cluster`/`any`；动作是 Publish/Subscribe/Admin。
//! broker 侧接入在后续步骤完成。

use std::collections::HashMap;
use std::path::Path;

use serde::Deserialize;

use crate::{evaluate, Action, Decision, Policy, PolicyEntry, Resource};

#[derive(Debug, Deserialize)]
struct PolicyFile {
    #[serde(default)]
    policies: Vec<SubjectPolicy>,
}

#[derive(Debug, Deserialize)]
struct SubjectPolicy {
    subject: String,
    #[serde(default)]
    entries: Vec<EntryDef>,
}

#[derive(Debug, Deserialize)]
struct EntryDef {
    resource: ResourceDef,
    #[serde(default)]
    actions: Vec<String>,
    #[serde(default = "allow_default")]
    effect: String,
}

fn allow_default() -> String {
    "Allow".to_string()
}

#[derive(Debug, Deserialize)]
struct ResourceDef {
    topic: Option<String>,
    group: Option<String>,
    #[serde(default)]
    cluster: bool,
    #[serde(default)]
    any: bool,
}

impl ResourceDef {
    fn to_resource(&self) -> Option<Resource> {
        if self.any {
            return Some(Resource::Any);
        }
        if self.cluster {
            return Some(Resource::Cluster);
        }
        if let Some(topic) = &self.topic {
            return Some(Resource::Topic(topic.clone()));
        }
        if let Some(group) = &self.group {
            return Some(Resource::Group(group.clone()));
        }
        None
    }
}

/// ACL 2.0 policy set keyed by subject.
/// 以 subject 为键的 ACL 2.0 策略集。
#[derive(Debug, Default)]
pub struct Acl2Policy {
    policies: HashMap<String, Policy>,
}

impl Acl2Policy {
    /// Load and validate a policy file.
    /// 加载并校验策略文件。
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let text = std::fs::read_to_string(path.as_ref()).map_err(|err| err.to_string())?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let file: PolicyFile = serde_json::from_str(text).map_err(|err| err.to_string())?;
        let mut policies = HashMap::new();
        for subject in file.policies {
            let mut entries = Vec::new();
            for entry in subject.entries {
                let resource = entry
                    .resource
                    .to_resource()
                    .ok_or_else(|| format!("subject {} has an empty resource", subject.subject))?;
                let mut actions = Vec::new();
                for action in entry.actions {
                    actions.push(match action.to_ascii_lowercase().as_str() {
                        "publish" => Action::Publish,
                        "subscribe" => Action::Subscribe,
                        "admin" => Action::Admin,
                        other => return Err(format!("unknown action: {other}")),
                    });
                }
                let effect = if entry.effect.eq_ignore_ascii_case("deny") {
                    Decision::Deny
                } else {
                    Decision::Allow
                };
                entries.push(PolicyEntry {
                    resource,
                    actions: actions.into_iter().collect(),
                    effect,
                });
            }
            policies.insert(subject.subject, Policy::new(entries));
        }
        Ok(Self { policies })
    }

    /// Evaluate one subject request; unknown subjects deny.
    /// 评估某个 subject 的请求；未知 subject 拒绝。
    pub fn evaluate(&self, subject: &str, resource: &Resource, action: Action) -> Decision {
        self.policies
            .get(subject)
            .map_or(Decision::Deny, |policy| evaluate(policy, resource, action))
    }

    /// True when the subject has any Admin action rule on Cluster/Any.
    /// 该 subject 是否有 Cluster/Any 上的 Admin 动作规则。
    pub fn has_admin_rules(&self, subject: &str) -> bool {
        self.policies.get(subject).is_some_and(|policy| {
            policy.entries.iter().any(|entry| {
                entry.actions.contains(&Action::Admin)
                    && matches!(entry.resource, Resource::Cluster | Resource::Any)
            })
        })
    }

    /// True when the subject has any Group/Any policy entry, so group-level
    /// subscribe checks are meaningful for it.
    /// 该 subject 是否包含 Group/Any 策略（据此启用组级订阅校验）。
    pub fn has_group_rules(&self, subject: &str) -> bool {
        self.policies.get(subject).is_some_and(|policy| {
            policy
                .entries
                .iter()
                .any(|entry| matches!(entry.resource, Resource::Group(_) | Resource::Any))
        })
    }

    pub fn subjects(&self) -> usize {
        self.policies.len()
    }

    pub fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::Acl2Policy;
    use crate::{Action, Decision, Resource};

    fn parse(text: &str) -> Acl2Policy {
        Acl2Policy::parse(text).unwrap()
    }

    #[test]
    fn loads_subject_and_allows_publish() {
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"topic":"orders"},"actions":["Publish"],"effect":"Allow"}]}]}"#,
        );
        assert_eq!(policy.subjects(), 1);
        assert_eq!(
            policy.evaluate("ak", &Resource::Topic("orders".into()), Action::Publish),
            Decision::Allow
        );
        assert_eq!(
            policy.evaluate("ak", &Resource::Topic("orders".into()), Action::Subscribe),
            Decision::Deny
        );
        assert_eq!(
            policy.evaluate("other", &Resource::Topic("orders".into()), Action::Publish),
            Decision::Deny
        );
    }

    #[test]
    fn wildcard_and_cluster_resources() {
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"topic":"*"},"actions":["Subscribe"]},
                {"resource":{"cluster":true},"actions":["Admin"],"effect":"Allow"}]}]}"#,
        );
        assert_eq!(
            policy.evaluate("ak", &Resource::Topic("anything".into()), Action::Subscribe),
            Decision::Allow
        );
        assert_eq!(
            policy.evaluate("ak", &Resource::Cluster, Action::Admin),
            Decision::Allow
        );
        assert_eq!(
            policy.evaluate("ak", &Resource::Group("g".into()), Action::Subscribe),
            Decision::Deny
        );
    }

    #[test]
    fn detects_group_rules() {
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"topic":"orders"},"actions":["Publish"]}]}]}"#,
        );
        assert!(!policy.has_group_rules("ak"));
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"group":"g"},"actions":["Subscribe"]}]}]}"#,
        );
        assert!(policy.has_group_rules("ak"));
        assert!(!policy.has_group_rules("other"));
    }

    #[test]
    fn detects_admin_rules() {
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"topic":"orders"},"actions":["Publish"]}]}]}"#,
        );
        assert!(!policy.has_admin_rules("ak"));
        let policy = parse(
            r#"{"policies":[{"subject":"ak","entries":[
                {"resource":{"cluster":true},"actions":["Admin"],"effect":"Deny"}]}]}"#,
        );
        assert!(policy.has_admin_rules("ak"));
    }

    #[test]
    fn rejects_bad_schema_and_unknown_actions() {
        assert!(Acl2Policy::parse("{}").unwrap().is_empty());
        assert!(Acl2Policy::parse(
            r#"{"policies":[{"subject":"ak","entries":[
            {"resource":{"topic":"t"},"actions":["Fly"]}]}]}"#
        )
        .is_err());
        assert!(Acl2Policy::parse(
            r#"{"policies":[{"subject":"ak","entries":[
            {"resource":{},"actions":["Publish"]}]}]}"#
        )
        .is_err());
    }
}
