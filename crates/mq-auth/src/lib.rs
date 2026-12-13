//! ACL 2.0 authorization foundation for RocketMQ 5.x.
//! RocketMQ 5.x ACL 2.0 授权基础模块。
//!
//! 5.5.1 replaces the flat topic/group ACL checks with a policy model: a subject
//! owns a set of policy entries, each granting actions on a resource, and an
//! evaluator produces an explicit Allow/Deny decision (default Deny). This crate
//! models that core; the authentication providers (static credentials, mTLS
//! contexts) and broker wiring arrive in later steps.
//! 5.5.1 用策略模型替代扁平的 topic/group ACL：subject 拥有若干策略条目，每条在某个
//! 资源上授予若干动作，评估器给出明确 Allow/Deny（默认 Deny）。本 crate 建模该核心；
//! 认证 provider（静态凭证、mTLS 上下文）与 broker 接入在后续步骤完成。

pub mod policy;
pub use policy::Acl2Policy;

use std::collections::HashSet;

/// Action requested on a resource.
/// 对资源请求的动作。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    Publish,
    Subscribe,
    Admin,
}

/// Resource addressed by an authorization request.
/// 授权请求指向的资源。
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Resource {
    Topic(String),
    Group(String),
    /// Cluster-wide/administrative resource.
    Cluster,
    /// Matches every resource.
    Any,
}

impl Resource {
    /// Wildcard-aware match used by policy entries.
    /// 策略条目使用的通配匹配。
    pub fn matches(&self, requested: &Resource) -> bool {
        match self {
            Resource::Any => true,
            Resource::Cluster => matches!(requested, Resource::Cluster),
            Resource::Topic(name) => match requested {
                Resource::Topic(requested_name) => name == "*" || name == requested_name,
                _ => false,
            },
            Resource::Group(name) => match requested {
                Resource::Group(requested_name) => name == "*" || name == requested_name,
                _ => false,
            },
        }
    }
}

/// Explicit decision.
/// 明确决策。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    Deny,
}

/// One policy rule.
/// 一条策略规则。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyEntry {
    pub resource: Resource,
    pub actions: HashSet<Action>,
    pub effect: Decision,
}

impl PolicyEntry {
    pub fn allow(resource: Resource, actions: impl IntoIterator<Item = Action>) -> Self {
        Self {
            resource,
            actions: actions.into_iter().collect(),
            effect: Decision::Allow,
        }
    }

    pub fn deny(resource: Resource, actions: impl IntoIterator<Item = Action>) -> Self {
        Self {
            resource,
            actions: actions.into_iter().collect(),
            effect: Decision::Deny,
        }
    }

    fn covers(&self, resource: &Resource, action: Action) -> bool {
        self.resource.matches(resource) && self.actions.contains(&action)
    }
}

/// A subject's policy set.
/// subject 的策略集合。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policy {
    pub entries: Vec<PolicyEntry>,
}

impl Policy {
    pub fn new(entries: Vec<PolicyEntry>) -> Self {
        Self { entries }
    }
}

/// Evaluates policies for one request; explicit Deny wins over Allow, and no
/// match defaults to Deny.
/// 评估一次请求；显式 Deny 优先于 Allow，无匹配默认 Deny。
pub fn evaluate(policy: &Policy, resource: &Resource, action: Action) -> Decision {
    let mut allowed = false;
    for entry in &policy.entries {
        if !entry.covers(resource, action) {
            continue;
        }
        if entry.effect == Decision::Deny {
            return Decision::Deny;
        }
        allowed = true;
    }
    if allowed {
        Decision::Allow
    } else {
        Decision::Deny
    }
}

#[cfg(test)]
mod tests {
    use super::{evaluate, Action, Decision, Policy, PolicyEntry, Resource};

    #[test]
    fn exact_topic_publish_is_allowed() {
        let policy = Policy::new(vec![PolicyEntry::allow(
            Resource::Topic("orders".into()),
            [Action::Publish],
        )]);
        assert_eq!(
            evaluate(&policy, &Resource::Topic("orders".into()), Action::Publish),
            Decision::Allow
        );
        assert_eq!(
            evaluate(
                &policy,
                &Resource::Topic("orders".into()),
                Action::Subscribe
            ),
            Decision::Deny
        );
        assert_eq!(
            evaluate(&policy, &Resource::Topic("other".into()), Action::Publish),
            Decision::Deny
        );
    }

    #[test]
    fn wildcard_and_any_resources_match() {
        let policy = Policy::new(vec![
            PolicyEntry::allow(Resource::Topic("*".into()), [Action::Publish]),
            PolicyEntry::allow(Resource::Any, [Action::Admin]),
        ]);
        assert_eq!(
            evaluate(
                &policy,
                &Resource::Topic("any-topic".into()),
                Action::Publish
            ),
            Decision::Allow
        );
        assert_eq!(
            evaluate(&policy, &Resource::Cluster, Action::Admin),
            Decision::Allow
        );
        assert_eq!(
            evaluate(&policy, &Resource::Group("g".into()), Action::Subscribe),
            Decision::Deny
        );
    }

    #[test]
    fn explicit_deny_wins_and_empty_policy_denies() {
        let policy = Policy::new(vec![
            PolicyEntry::allow(Resource::Topic("orders".into()), [Action::Publish]),
            PolicyEntry::deny(Resource::Topic("orders".into()), [Action::Publish]),
        ]);
        assert_eq!(
            evaluate(&policy, &Resource::Topic("orders".into()), Action::Publish),
            Decision::Deny
        );
        assert_eq!(
            evaluate(
                &Policy::default(),
                &Resource::Topic("orders".into()),
                Action::Publish
            ),
            Decision::Deny
        );
    }
}
