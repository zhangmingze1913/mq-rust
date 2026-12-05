//! R664: fail-stop abort marker and graceful-shutdown checkpoint.
use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(id: &str) -> StoredMessage {
    StoredMessage {
        msg_id: id.into(),
        topic: "abort-topic".into(),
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
        body: Bytes::from_static(b"abort-body"),
        properties: String::new(),
    }
}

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
fn abort_blocks_writes_until_cleared() {
    let dir = temp_dir("abort");
    let store = BrokerStore::open(&dir, 1).expect("open store");
    store
        .append(message("before-abort"))
        .expect("append before abort");

    store.abort("disk failure injected");
    assert!(store.aborted());
    assert_eq!(
        store.abort_reason().as_deref(),
        Some("disk failure injected")
    );
    let err = store
        .append(message("after-abort"))
        .expect_err("append must fail");
    assert!(err.to_string().contains("aborted"), "err: {err}");
    assert!(dir.join("abort.json").exists());

    // Reopening keeps the fail-stop state until the marker is cleared.
    drop(store);
    let store = BrokerStore::open(&dir, 1).expect("reopen store");
    assert!(store.aborted());
    assert!(store.append(message("after-reopen")).is_err());
    store.clear_abort();
    assert!(!store.aborted());
    store
        .append(message("after-clear"))
        .expect("append after clear");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_records_counts_for_the_next_start() {
    let dir = temp_dir("checkpoint");
    let store = BrokerStore::open(&dir, 1).expect("open store");
    for seq in 0..3 {
        store.append(message(&format!("cp-{seq}"))).expect("append");
    }
    store.checkpoint().expect("write checkpoint");

    let text = std::fs::read_to_string(dir.join("checkpoint.json")).expect("checkpoint file");
    let json: serde_json::Value = serde_json::from_str(&text).expect("checkpoint json");
    assert_eq!(json.get("messages").and_then(|v| v.as_i64()), Some(3));
    assert!(
        json.get("commitlog_bytes")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            > 0
    );
    assert_eq!(json.get("topics").and_then(|v| v.as_i64()), Some(1));

    drop(store);
    let store = BrokerStore::open(&dir, 1).expect("reopen store");
    assert!(!store.aborted(), "a checkpoint run is not aborted");
    let (messages, _, _) = store.read("abort-topic", 0, 0, 8).expect("read");
    assert_eq!(messages.len(), 3);

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
