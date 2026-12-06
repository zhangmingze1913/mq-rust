//! R772: RESUME_CHECK_HALF_MESSAGE resets a half message's check counter.
use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_common::now_ms;
use mq_protocol::message::StoredMessage;

fn half_message(seq: u64) -> StoredMessage {
    StoredMessage {
        msg_id: format!("half-{seq}"),
        topic: "half-topic".into(),
        queue_id: 0,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 10911,
        store_timestamp: now_ms(),
        store_host: [127, 0, 0, 1],
        store_port: 10911,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from_static(b"half-body"),
        properties: "@@TRANSACTION_ID\u{1}tx-1\u{2}".to_string(),
    }
}

#[test]
fn resume_half_resets_check_count() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-resume-half-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open(&dir, 1).expect("open store");
    let msg = half_message(1);
    store.prepare_half(msg.clone()).expect("prepare half");

    // Simulate one check, then resume: the counter must be back to zero.
    store.mark_checked(&msg.msg_id);
    let pending = store.pending_half();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].check_count, 1);

    assert!(store.resume_half(&msg.msg_id), "known half message");
    let pending = store.pending_half();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].check_count, 0, "check counter reset");

    assert!(!store.resume_half("missing-id"), "unknown id is rejected");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
