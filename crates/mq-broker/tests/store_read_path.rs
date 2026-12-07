//! Cross-module integration test: append -> CQ/memory read -> id lookup ->
//! key query, then reopen the store and read the same messages again.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::{new_msg_id, StoredMessage};

fn message(topic: &str, body: &str, key: &str) -> StoredMessage {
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
        properties: format!("KEYS\u{1}{key}\u{2}UNIQ_KEY\u{1}{msg_id}\u{2}"),
    }
}

fn temp_store(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-{tag}-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn append_read_and_lookup_roundtrip() {
    let dir = temp_store("read-path");
    let store = BrokerStore::open(&dir, 4).expect("open");
    let first = message("ITTopic", "body-0", "key-0");
    let first_id = first.msg_id.clone();
    let saved = store.append(first).expect("append");
    assert_eq!(saved.queue_offset, 0);

    let batch: Vec<_> = (1..=3)
        .map(|i| message("ITTopic", &format!("body-{i}"), &format!("key-{i}")))
        .collect();
    let batch_ids: Vec<String> = batch.iter().map(|m| m.msg_id.clone()).collect();
    let saved = store.append_batch(batch).expect("append_batch");
    assert_eq!(saved.len(), 3);

    let (messages, _, _) = store.read("ITTopic", 0, 0, 10).expect("read");
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0].msg_id, first_id);
    assert_eq!(messages[3].msg_id, batch_ids[2]);
    assert!(messages[3].properties.contains("UNIQ_KEY"));

    let by_id = store.message_by_id(&first_id).expect("message_by_id");
    assert_eq!(by_id.body.as_ref(), b"body-0");

    let by_key = store
        .query_by_key("ITTopic", "key-2", 10)
        .expect("query_by_key");
    assert_eq!(by_key.len(), 1);
    assert_eq!(by_key[0].msg_id, batch_ids[1]);

    drop(store);
    let reopened = BrokerStore::open(&dir, 4).expect("reopen");
    let (messages, _, _) = reopened
        .read("ITTopic", 0, 0, 10)
        .expect("read after reopen");
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[0].msg_id, first_id);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
