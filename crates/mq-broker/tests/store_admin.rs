//! Integration test: topic permissions and admin metadata persist across restart.

use mq_broker::store::BrokerStore;

#[test]
fn topic_and_permissions_survive_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-it-admin-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 4).expect("open");

    store.create_topic("AdminTopic");
    assert!(store.topic_names().contains(&"AdminTopic".to_string()));
    store.set_topic_perm("AdminTopic", 6);
    assert_eq!(store.topic_perm("AdminTopic"), 6);
    store.create_subscription_group("AdminGroup");
    assert!(store
        .subscription_groups()
        .contains(&"AdminGroup".to_string()));
    drop(store);

    let reopened = BrokerStore::open(&dir, 4).expect("reopen");
    assert!(reopened.topic_names().contains(&"AdminTopic".to_string()));
    assert_eq!(reopened.topic_perm("AdminTopic"), 6);
    assert!(reopened
        .subscription_groups()
        .contains(&"AdminGroup".to_string()));
    reopened.delete_topic("AdminTopic");
    assert!(!reopened.topic_names().contains(&"AdminTopic".to_string()));
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
