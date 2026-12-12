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
}
