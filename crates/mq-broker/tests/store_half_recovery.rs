//! Integration test: half (transaction) messages survive a store restart.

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
        properties: format!("UNIQ_KEY\u{1}{msg_id}\u{2}TRAN_MSG\u{1}true\u{2}"),
    }
}

#[test]
fn half_message_survives_reopen_and_commits() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-half-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 4).expect("open");
    let msg = message("HalfTopic", "half-body");
    let msg_id = msg.msg_id.clone();
    store.prepare_half(msg).expect("prepare_half");
    assert!(store.find_half(&msg_id, &msg_id).is_some());
    drop(store);

    let reopened = BrokerStore::open(&dir, 4).expect("reopen");
    let recovered = reopened
        .find_half(&msg_id, &msg_id)
        .expect("recovered half");
    assert_eq!(recovered.body.as_ref(), b"half-body");
    let committed = reopened
        .commit_half(&msg_id, &msg_id)
        .expect("commit_half")
        .expect("committed message");
    assert_eq!(committed.topic, "HalfTopic");
    assert!(reopened.find_half(&msg_id, &msg_id).is_none());
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
