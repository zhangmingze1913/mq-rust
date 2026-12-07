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

    let _ = std::fs::remove_dir_all(&dir);
}
