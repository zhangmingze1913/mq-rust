use super::BrokerStore;

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn lite_subscription_actions() {
    let dir = temp_dir("lite-subs");
    let store = BrokerStore::open(&dir, 1).unwrap();
    let topics = |list: &[&str]| {
        list.iter()
            .map(|topic| topic.to_string())
            .collect::<Vec<_>>()
    };

    assert_eq!(
        store.sync_lite_subscription("g", "bind", "PARTIAL_ADD", &topics(&["a", "b"])),
        2
    );
    assert_eq!(
        store.sync_lite_subscription("g", "bind", "PARTIAL_ADD", &topics(&["b", "c"])),
        3
    );
    assert_eq!(
        store.lite_subscriptions("g", "bind"),
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );

    assert_eq!(
        store.sync_lite_subscription("g", "bind", "PARTIAL_REMOVE", &topics(&["b"])),
        2
    );
    assert_eq!(
        store.lite_subscriptions("g", "bind"),
        vec!["a".to_string(), "c".to_string()]
    );

    assert_eq!(
        store.sync_lite_subscription("g", "bind", "COMPLETE_ADD", &topics(&["z"])),
        1
    );
    assert_eq!(store.lite_subscriptions("g", "bind"), vec!["z".to_string()]);

    assert_eq!(
        store.sync_lite_subscription("g", "bind", "COMPLETE_REMOVE", &[]),
        0
    );
    assert!(store.lite_subscriptions("g", "bind").is_empty());

    // Per-client references: removing one client keeps lite topics still
    // subscribed by another client in the same group/bind.
    assert_eq!(
        store.sync_lite_subscription_for_client("c1", "cg", "bind", "PARTIAL_ADD", &topics(&["x"])),
        1
    );
    assert_eq!(
        store.sync_lite_subscription_for_client(
            "c2",
            "cg",
            "bind",
            "PARTIAL_ADD",
            &topics(&["x", "y"])
        ),
        2
    );
    assert_eq!(store.lite_subscription_count(), 3);
    assert_eq!(
        store.sync_lite_subscription_for_client("c1", "cg", "bind", "COMPLETE_REMOVE", &[]),
        0
    );
    assert_eq!(
        store.lite_subscriptions("cg", "bind"),
        vec!["x".to_string(), "y".to_string()]
    );
    assert_eq!(store.lite_subscription_count(), 2);
    assert_eq!(
        store.sync_lite_subscription_for_client("c2", "cg", "bind", "COMPLETE_REMOVE", &[]),
        0
    );
    assert!(store.lite_subscriptions("cg", "bind").is_empty());
    assert_eq!(store.lite_subscription_count(), 0);

    // Same client switching bind topic: topics live under the requested bind,
    // while the client's group identity stays the first group; COMPLETE_REMOVE
    // clears every bind of the client.
    assert_eq!(
        store.sync_lite_subscription_for_client(
            "switch-client",
            "switch-group",
            "bind-a",
            "PARTIAL_ADD",
            &topics(&["a"])
        ),
        1
    );
    assert_eq!(
        store.sync_lite_subscription_for_client(
            "switch-client",
            "switch-group",
            "bind-b",
            "PARTIAL_ADD",
            &topics(&["b"])
        ),
        2
    );
    assert_eq!(
        store.lite_subscriptions("switch-group", "bind-a"),
        vec!["a".to_string()]
    );
    assert_eq!(
        store.lite_subscriptions("switch-group", "bind-b"),
        vec!["b".to_string()]
    );
    assert_eq!(
        store.sync_lite_subscription_for_client(
            "switch-client",
            "switch-group",
            "bind-b",
            "COMPLETE_REMOVE",
            &[]
        ),
        0
    );
    assert!(store.lite_subscriptions("switch-group", "bind-a").is_empty());
    assert!(store.lite_subscriptions("switch-group", "bind-b").is_empty());

    // gRPC client-owned subscriptions: removing one owner keeps the topic for
    // the other, removing the last owner drops it.
    store.set_client_subscriptions(
        "ca",
        "sg",
        &[("t1".to_string(), "*".to_string(), "TAG".to_string())],
    );
    store.set_client_subscriptions(
        "cb",
        "sg",
        &[("t1".to_string(), "*".to_string(), "TAG".to_string())],
    );
    assert_eq!(
        store.subscription("sg", "t1"),
        Some(("*".to_string(), "TAG".to_string()))
    );
    store.remove_client_subscriptions("ca");
    assert!(store.subscription("sg", "t1").is_some());
    store.remove_client_subscriptions("cb");
    assert!(store.subscription("sg", "t1").is_none());

    let _ = std::fs::remove_dir_all(&dir);
}
