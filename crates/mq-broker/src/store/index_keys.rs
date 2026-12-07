//! Index-key extraction for the message-index file.

use mq_protocol::message::StoredMessage;

/// Visit each index key (KEYS values plus the message id) without allocating.
pub(super) fn for_each_index_key(msg: &StoredMessage, mut visit: impl FnMut(&str)) {
    let mut keys: Vec<&str> = Vec::with_capacity(4);
    if let Some(value) = mq_protocol::message::property_value_ref(&msg.properties, "KEYS") {
        keys.extend(value.split_whitespace());
    }
    keys.push(msg.msg_id.as_str());
    keys.sort_unstable();
    keys.dedup();
    for key in keys {
        visit(key);
    }
}

pub(super) fn index_keys(msg: &StoredMessage) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(value) = mq_protocol::message::property_value(&msg.properties, "KEYS") {
        keys.extend(value.split_whitespace().map(str::to_string));
    }
    keys.push(msg.msg_id.clone());
    keys.sort();
    keys.dedup();
    keys
}

pub(super) fn index_capacity() -> (u32, u32) {
    if cfg!(test) {
        (4096, 65536)
    } else {
        (5_000_000, 20_000_000)
    }
}
