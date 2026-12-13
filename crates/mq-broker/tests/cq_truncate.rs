//! Consume-queue truncation used by compaction/recovery.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(seq: usize) -> StoredMessage {
    StoredMessage {
        msg_id: format!("cq-truncate-{seq}"),
        topic: "cq-truncate-topic".into(),
        queue_id: 0,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: mq_common::now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 0,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port: 0,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from(format!("body-{seq}").into_bytes()),
        properties: String::new(),
    }
}

#[test]
fn truncate_cq_removes_tail_and_reads_prefix() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-truncate-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
    for seq in 0..3 {
        store.append(message(seq)).unwrap();
    }
    assert_eq!(
        store.read("cq-truncate-topic", 0, 0, 10).unwrap().0.len(),
        3
    );

    let (before, after) = store.truncate_cq("cq-truncate-topic", 0, 1).unwrap();
    assert_eq!((before, after), (3, 1));
    let (messages, _, _) = store.read("cq-truncate-topic", 0, 0, 10).unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body.as_ref(), b"body-0");

    store.append(message(3)).unwrap();
    let (messages, _, _) = store.read("cq-truncate-topic", 0, 0, 10).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].body.as_ref(), b"body-3");
}
