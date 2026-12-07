//! Integration test for delayed scheduling and half-message helpers.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::{new_msg_id, StoredMessage};

fn message(topic: &str, body: &str) -> StoredMessage {
    let msg_id = new_msg_id();
    StoredMessage {
        msg_id: msg_id.clone(),
        topic: topic.to_string(),
        queue_id: 0,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: mq_common::now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 10911,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port: 10911,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from(body.as_bytes().to_vec()),
        properties: format!("UNIQ_KEY\u{1}{msg_id}\u{2}"),
    }
}

#[test]
fn delayed_message_is_due_and_cancellable() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-delay-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 4).expect("open");

    let due = message("DelayTopic", "due-body");
    let due_id = due.msg_id.clone();
    store.schedule_delay(due, mq_common::now_ms() - 1);

    let messages = store.due_delayed(mq_common::now_ms());
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].msg_id, due_id);

    let cancelled = message("DelayTopic", "cancel-body");
    let cancelled_id = cancelled.msg_id.clone();
    store.schedule_delay(cancelled, mq_common::now_ms() + 60_000);
    assert!(store.cancel_delay(&cancelled_id).is_some());
    assert!(store.cancel_delay(&cancelled_id).is_none());

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
