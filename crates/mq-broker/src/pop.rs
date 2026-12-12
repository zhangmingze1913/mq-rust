//! POP receipt handles and lease helpers shared by the Remoting and gRPC paths.
//! 供 Remoting 与 gRPC 路径共用的 POP 收据句柄与租约辅助。
//!
//! A receipt handle encodes the consumer group, topic, queue and offset so an
//! `AckMessage`/`ChangeInvisibleTime` request can be validated without holding a
//! server-side session. RocketMQ 5.x reuses the same idea for Remoting POP; this
//! module is the single place that owns the wire format.
//! 收据句柄编码消费组、topic、队列与位点，使 `AckMessage`/`ChangeInvisibleTime`
//! 请求无需服务端会话即可校验。RocketMQ 5.x 的 Remoting POP 使用同一思路；本模块
//! 统一维护该线格式。

// Lease manager is wired into the Remoting POP handler in the next step.
#![allow(dead_code)]

/// Encode a POP receipt handle (`group \u{1} topic \u{1} queue \u{1} offset`).
/// 编码 POP 收据句柄（`group \u{1} topic \u{1} queue \u{1} offset`）。
pub(crate) fn encode_receipt(group: &str, topic: &str, queue_id: i32, offset: i64) -> String {
    format!("{group}\u{1}{topic}\u{1}{queue_id}\u{1}{offset}")
}

/// Decode a receipt handle, returning `None` for malformed input.
/// 解码收据句柄，格式非法时返回 `None`。
pub(crate) fn decode_receipt(handle: &str) -> Option<(String, String, i32, i64)> {
    let mut parts = handle.split('\u{1}');
    let group = parts.next()?;
    let topic = parts.next()?;
    let queue_id = parts.next()?.parse().ok()?;
    let offset = parts.next()?.parse().ok()?;
    if parts.next().is_some() || group.is_empty() || topic.is_empty() {
        return None;
    }
    Some((group.to_string(), topic.to_string(), queue_id, offset))
}

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Identity of one POP delivery attempt.
/// 一次 POP 投递尝试的标识。
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct LeaseKey {
    pub group: String,
    pub topic: String,
    pub queue_id: i32,
    pub offset: i64,
}

impl LeaseKey {
    pub(crate) fn new(group: &str, topic: &str, queue_id: i32, offset: i64) -> Self {
        Self {
            group: group.to_string(),
            topic: topic.to_string(),
            queue_id,
            offset,
        }
    }
}

/// A leased message: invisible until `visible_at`, with the attempt id echoed by
/// the client on ack/change-invisible requests.
/// 已租出的消息：在 `visible_at` 前不可见；ack/change-invisible 请求回传 attempt id。
#[derive(Clone, Debug)]
pub(crate) struct Lease {
    pub visible_at: Instant,
    pub attempt_id: String,
}

/// In-memory POP lease table (5.x invisible-time semantics).
/// 内存 POP 租约表（5.x 不可见时间语义）。
#[derive(Default)]
pub(crate) struct PopLeaseManager {
    leases: Mutex<HashMap<LeaseKey, Lease>>,
}

impl PopLeaseManager {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Reserve a delivery attempt; an existing lease for the same key is
    /// extended (the message stays invisible rather than being handed out twice).
    /// 预留一次投递；同一 key 的既有租约会被延长（消息保持不可见，避免重复投递）。
    pub(crate) fn reserve(
        &self,
        key: LeaseKey,
        invisible: Duration,
        attempt_id: &str,
        now: Instant,
    ) -> Lease {
        let lease = Lease {
            visible_at: now + invisible,
            attempt_id: attempt_id.to_string(),
        };
        self.leases
            .lock()
            .expect("pop lease lock")
            .insert(key, lease.clone());
        lease
    }

    /// True while the lease has not expired.
    /// 租约未过期时返回 true。
    pub(crate) fn is_invisible(&self, key: &LeaseKey, now: Instant) -> bool {
        self.leases
            .lock()
            .expect("pop lease lock")
            .get(key)
            .is_some_and(|lease| lease.visible_at > now)
    }

    /// Extend the invisible window of an existing lease (ChangeInvisibleTime).
    /// 延长既有租约的不可见窗口（ChangeInvisibleTime）。
    pub(crate) fn change_invisible(
        &self,
        key: &LeaseKey,
        invisible: Duration,
        now: Instant,
    ) -> Option<Lease> {
        let mut leases = self.leases.lock().expect("pop lease lock");
        let lease = leases.get_mut(key)?;
        lease.visible_at = now + invisible;
        Some(lease.clone())
    }

    /// Acknowledge the message, removing its lease. Returns false when the lease
    /// was already gone or expired.
    /// 确认消息并移除租约；租约已不存在或已过期时返回 false。
    pub(crate) fn ack(&self, key: &LeaseKey, now: Instant) -> bool {
        let mut leases = self.leases.lock().expect("pop lease lock");
        match leases.get(key) {
            Some(lease) if lease.visible_at > now => {
                leases.remove(key);
                true
            }
            Some(_) => {
                leases.remove(key);
                false
            }
            None => false,
        }
    }

    /// Remove and return leases whose invisible window has elapsed, so the caller
    /// can make them visible again (revive).
    /// 移除并返回已过期的租约，供调用方重新可见（revive）。
    pub(crate) fn revive_expired(&self, now: Instant) -> Vec<LeaseKey> {
        let mut leases = self.leases.lock().expect("pop lease lock");
        let expired: Vec<LeaseKey> = leases
            .iter()
            .filter(|(_, lease)| lease.visible_at <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in &expired {
            leases.remove(key);
        }
        expired
    }

    pub(crate) fn len(&self) -> usize {
        self.leases.lock().expect("pop lease lock").len()
    }
}

#[cfg(test)]
mod tests {
    use super::{decode_receipt, encode_receipt};

    #[test]
    fn receipt_roundtrip_and_rejects_malformed() {
        let handle = encode_receipt("group-a", "TopicA", 7, 42);
        assert_eq!(
            decode_receipt(&handle),
            Some(("group-a".into(), "TopicA".into(), 7, 42))
        );
        assert_eq!(decode_receipt("missing-fields"), None);
        assert_eq!(decode_receipt("\u{1}TopicA\u{1}0\u{1}1"), None);
        assert_eq!(decode_receipt("group\u{1}TopicA\u{1}x\u{1}1"), None);
        assert_eq!(decode_receipt("g\u{1}t\u{1}0\u{1}1\u{1}extra"), None);
    }

    #[test]
    fn lease_lifecycle() {
        use super::{LeaseKey, PopLeaseManager};
        use std::time::{Duration, Instant};

        let now = Instant::now();
        let key = LeaseKey::new("g", "TopicA", 1, 9);
        let manager = PopLeaseManager::new();
        manager.reserve(key.clone(), Duration::from_secs(10), "attempt-1", now);
        assert!(manager.is_invisible(&key, now + Duration::from_secs(9)));
        assert!(!manager.is_invisible(&key, now + Duration::from_secs(10)));

        assert!(manager
            .change_invisible(&key, Duration::from_secs(30), now)
            .is_some());
        assert!(manager.is_invisible(&key, now + Duration::from_secs(20)));
        assert!(manager.ack(&key, now + Duration::from_secs(1)));
        assert_eq!(manager.len(), 0);
        assert!(!manager.ack(&key, now));

        manager.reserve(key.clone(), Duration::from_secs(5), "attempt-2", now);
        let expired = manager.revive_expired(now + Duration::from_secs(6));
        assert_eq!(expired, vec![key]);
        assert_eq!(manager.len(), 0);
    }
}
