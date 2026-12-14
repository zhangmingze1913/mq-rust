#![cfg(feature = "rocksdb")]

//! RocksDB CQ mirror integration: appends create a RocksDB database per queue.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(body: &str) -> StoredMessage {
    StoredMessage {
        msg_id: "rocks-cq-1".into(),
        topic: "rocks-cq-topic".into(),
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
        body: Bytes::from(body.to_string().into_bytes()),
        properties: String::new(),
    }
}

fn find_rocksdb(dir: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path
                .file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.ends_with(".rocksdb"))
                .unwrap_or(false)
            {
                return true;
            }
            if find_rocksdb(&path) {
                return true;
            }
        }
    }
    false
}

#[test]
fn broker_appends_create_a_rocksdb_mirror() {
    std::env::set_var("MQ_ROCKSDB_CQ", "1");
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-rocks-cq-integration-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
    store.append(message("rocks-body")).unwrap();
    assert!(find_rocksdb(&dir), "no rocksdb mirror under {dir:?}");

    // RocksDB timer timeline mirrors scheduled/cancelled delays.
    mq_broker::store::enable_timer_timeline(&dir).unwrap();
    store.schedule_delay(message("delay-body"), mq_common::now_ms() + 60_000);
    assert_eq!(mq_broker::store::timer_timeline_len(), 1);
    let _ = store.cancel_delay("rocks-cq-1");
    assert_eq!(mq_broker::store::timer_timeline_len(), 0);

    // A due delay is delivered through the timeline.
    let now = mq_common::now_ms();
    store.schedule_delay(message("due-body"), now);
    assert_eq!(mq_broker::store::timer_timeline_len(), 1);
    let due = store.due_delayed(now + 1);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].body.as_ref(), b"due-body");
    assert_eq!(mq_broker::store::timer_timeline_len(), 0);

    // Recovered delays are re-inserted into the timeline after a restart.
    let future = mq_common::now_ms() + 60_000;
    store.schedule_delay(message("restart-body"), future);
    drop(store);
    let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
    assert_eq!(mq_broker::store::timer_timeline_len(), 1);
    let due = store.due_delayed(future + 1);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].body.as_ref(), b"restart-body");

    std::env::remove_var("MQ_ROCKSDB_CQ");
    let _ = std::fs::remove_dir_all(&dir);
}
