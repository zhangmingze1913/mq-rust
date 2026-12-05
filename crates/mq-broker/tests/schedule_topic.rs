//! R652: delayed messages are mirrored into 4.9.8 `SCHEDULE_TOPIC_XXXX`.
use bytes::Bytes;
use mq_broker::store::{schedule_level_for_delay_ms, BrokerStore, SCHEDULE_TOPIC};
use mq_protocol::message::StoredMessage;

fn message() -> StoredMessage {
    StoredMessage {
        msg_id: "schedule-msg-1".into(),
        topic: "delay-real-topic".into(),
        queue_id: 2,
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
        body: Bytes::from_static(b"delayed-body"),
        properties: "TAGS\u{1}delayed\u{2}".into(),
    }
}

#[test]
fn delayed_messages_land_in_the_schedule_topic() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-schedule-topic-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open(&dir, 4).expect("open store");

    let due = mq_common::now_ms() + 10_500;
    store.schedule_delay(message(), due);

    assert_eq!(schedule_level_for_delay_ms(1_000), 1);
    assert_eq!(schedule_level_for_delay_ms(10_500), 4);
    assert_eq!(schedule_level_for_delay_ms(7_200_000), 18);

    let (messages, _, _) = store
        .read(SCHEDULE_TOPIC, 3, 0, 8)
        .expect("read schedule topic");
    assert_eq!(messages.len(), 1, "one scheduled copy");
    let scheduled = &messages[0];
    assert_eq!(scheduled.topic, SCHEDULE_TOPIC);
    assert_eq!(scheduled.queue_id, 3, "delay level 4 -> queue 3");
    assert_eq!(&scheduled.body[..], b"delayed-body");
    assert!(
        scheduled
            .properties
            .contains("REAL_TOPIC\u{1}delay-real-topic\u{2}"),
        "properties: {}",
        scheduled.properties
    );
    assert!(scheduled.properties.contains("REAL_QUEUE_ID\u{1}2\u{2}"));
    assert!(scheduled.properties.contains("DELAY_LEVEL\u{1}4\u{2}"));

    // The original payload is still queued for delivery by the scheduler.
    store.cancel_delay("schedule-msg-1");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delayed_queue_is_recovered_from_the_schedule_topic() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-schedule-recover-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let store = BrokerStore::open(&dir, 4).expect("open store");
    let due = mq_common::now_ms() + 10_500;
    store.schedule_delay(message(), due);
    assert!(store.due_delayed(mq_common::now_ms()).is_empty());
    drop(store);

    // Re-opening the store re-scans SCHEDULE_TOPIC_XXXX (4.9.8 restart path).
    let store = BrokerStore::open(&dir, 4).expect("reopen store");
    let restored = store.due_delayed(mq_common::now_ms() + 60_000);
    assert_eq!(restored.len(), 1, "delay queue recovered after restart");
    let msg = &restored[0];
    assert_eq!(msg.topic, "delay-real-topic");
    assert_eq!(msg.queue_id, 2);
    assert_eq!(&msg.body[..], b"delayed-body");
    assert!(
        !msg.properties.contains("REAL_TOPIC"),
        "REAL_* must be stripped: {}",
        msg.properties
    );
    assert!(msg.properties.contains("TAGS\u{1}delayed\u{2}"));

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn recalled_delay_is_not_resurrected_after_restart() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-schedule-recall-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let store = BrokerStore::open(&dir, 4).expect("open store");
    let mut recalled = message();
    recalled.msg_id = "recalled-msg".into();
    store.schedule_delay(recalled, mq_common::now_ms() + 10_500);
    assert!(store.cancel_delay("recalled-msg").is_some());

    let mut kept = message();
    kept.msg_id = "kept-msg".into();
    store.schedule_delay(kept, mq_common::now_ms() + 10_500);
    drop(store);

    let store = BrokerStore::open(&dir, 4).expect("reopen store");
    let restored = store.due_delayed(mq_common::now_ms() + 60_000);
    assert_eq!(restored.len(), 1, "only the non-recalled delay recovers");
    assert_eq!(restored[0].msg_id, "kept-msg");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
