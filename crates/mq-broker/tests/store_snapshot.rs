//! R668: checkpoint snapshot enables a replay-free start (G4 fast start).
use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(id: &str, body: &'static [u8]) -> StoredMessage {
    StoredMessage {
        msg_id: id.into(),
        topic: "snapshot-topic".into(),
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
        body: Bytes::from_static(body),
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
fn checkpoint_snapshot_skips_commitlog_replay() {
    let dir = temp_dir("snapshot");
    let store = BrokerStore::open(&dir, 1).expect("open store");
    for seq in 0..3 {
        store
            .append(message(&format!("snap-{seq}"), b"snapshot-body"))
            .expect("append");
    }
    store.checkpoint().expect("checkpoint");
    assert!(dir.join("checkpoint.json").exists());
    assert!(dir.join("snapshot.bin").exists());
    drop(store);

    let store = BrokerStore::open(&dir, 1).expect("reopen store");
    assert!(
        store.restored_from_snapshot(),
        "a current snapshot must skip the commitlog replay"
    );
    let (messages, _, _) = store.read("snapshot-topic", 0, 0, 8).expect("read");
    assert_eq!(messages.len(), 3);

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn snapshot_is_ignored_after_the_commitlog_grows() {
    let dir = temp_dir("snapshot-stale");
    let store = BrokerStore::open(&dir, 1).expect("open store");
    for seq in 0..2 {
        store
            .append(message(&format!("stale-{seq}"), b"stale-body"))
            .expect("append");
    }
    store.checkpoint().expect("checkpoint");
    // A new write after the checkpoint makes the snapshot stale.
    store
        .append(message("stale-2", b"stale-body"))
        .expect("append after checkpoint");
    drop(store);

    let store = BrokerStore::open(&dir, 1).expect("reopen store");
    assert!(
        !store.restored_from_snapshot(),
        "a stale snapshot must fall back to replay"
    );
    let (messages, _, _) = store.read("snapshot-topic", 0, 0, 8).expect("read");
    assert_eq!(messages.len(), 3, "replay picked up the newer message");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
