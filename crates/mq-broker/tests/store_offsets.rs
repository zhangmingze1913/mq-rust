//! Integration test: consumer offsets persist across a store restart.

use mq_broker::store::BrokerStore;

#[test]
fn consumer_offset_survives_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-offsets-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 4).expect("open");

    store.update_offset("G1", "OffsetTopic", 0, 42);
    store.update_offset("G1", "OffsetTopic", 1, 7);
    assert_eq!(store.query_offset("G1", "OffsetTopic", 0), 42);
    assert!(store.try_query_offset("G2", "OffsetTopic", 0).is_none());
    drop(store);

    let reopened = BrokerStore::open(&dir, 4).expect("reopen");
    assert_eq!(reopened.query_offset("G1", "OffsetTopic", 0), 42);
    assert_eq!(reopened.query_offset("G1", "OffsetTopic", 1), 7);
    let offsets = reopened.consumer_offsets("G1");
    assert_eq!(offsets.len(), 2);
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
