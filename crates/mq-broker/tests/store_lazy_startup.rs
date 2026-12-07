//! Integration test for the lazy startup path: messages written by a normal
//! store must be readable after reopening with `open_lazy`, and the on-demand
//! id index must resolve them.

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
fn lazy_open_reads_messages_and_builds_id_index() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-lazy-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let store = BrokerStore::open(&dir, 4).expect("open");
    let messages: Vec<StoredMessage> = (0..5)
        .map(|i| message("LazyTopic", &format!("lazy-body-{i}")))
        .collect();
    let ids: Vec<String> = messages.iter().map(|m| m.msg_id.clone()).collect();
    store.append_batch(messages).expect("append_batch");
    drop(store);

    let lazy = BrokerStore::open_lazy(&dir, 4, 1).expect("open_lazy");
    let (read, _, _) = lazy.read("LazyTopic", 0, 0, 10).expect("lazy read");
    assert_eq!(read.len(), 5);
    assert_eq!(read[0].msg_id, ids[0]);
    assert_eq!(read[4].msg_id, ids[4]);

    let found = lazy.message_by_id(&ids[2]).expect("lazy id lookup");
    assert_eq!(found.body.as_ref(), b"lazy-body-2");

    drop(lazy);
    let _ = std::fs::remove_dir_all(&dir);
}
