//! Integration test for the subscription/consumer/producer registries.

use mq_broker::store::BrokerStore;

#[test]
fn subscription_and_consumer_registry_roundtrip() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-subs-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 4).expect("open");

    store.register_subscription("G1", "TopicA", "*", "TAG");
    assert_eq!(
        store.subscription("G1", "TopicA"),
        Some(("*".to_string(), "TAG".to_string()))
    );
    assert!(store.remove_subscription("G1", "TopicA").is_some());
    assert!(store.subscription("G1", "TopicA").is_none());

    store.register_consumer_model("G1", "BROADCASTING");
    assert!(store.is_broadcast_consumer("G1"));
    store.register_consumer_model("G1", "CLUSTERING");
    assert!(!store.is_broadcast_consumer("G1"));

    store.register_consumer_addr("G1", "client-1", "127.0.0.1:1000");
    assert_eq!(store.consumer_addr("client-1"), "127.0.0.1:1000");

    store.register_producer("PG", "producer-1", "127.0.0.1:2000");
    assert_eq!(store.producer_addr("producer-1"), "127.0.0.1:2000");
    assert!(store
        .producer_clients("PG")
        .contains(&"producer-1".to_string()));

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
