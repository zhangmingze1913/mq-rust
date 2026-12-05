//! R678: lazy startup seeds queue lengths from the ConsumeQueue and serves
//! messages on demand instead of replaying the whole commitlog.
use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(seq: u64) -> StoredMessage {
    StoredMessage {
        msg_id: format!("lazy-{seq}"),
        topic: "lazy-topic".into(),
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
        body: Bytes::from(format!("lazy-body-{seq}").into_bytes()),
        properties: String::new(),
    }
}

#[test]
fn lazy_open_serves_messages_on_demand() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..100 {
            store.append(message(seq)).expect("append");
        }
    }

    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    assert_eq!(store.max_offset("lazy-topic", 0), 100, "length from CQ");
    let (messages, start, end) = store.read("lazy-topic", 0, 0, 10).expect("read");
    assert_eq!(messages.len(), 10);
    assert_eq!(start, 0);
    assert_eq!(end, 100);
    assert_eq!(&messages[0].body[..], b"lazy-body-0");

    // Writes continue from the CQ-derived length instead of offset 0.
    let saved = store.append(message(100)).expect("append after lazy open");
    assert_eq!(saved.queue_offset, 100);
    assert_eq!(store.max_offset("lazy-topic", 0), 101);
    let (messages, _, _) = store.read("lazy-topic", 0, 100, 5).expect("read tail");
    assert_eq!(messages.len(), 1);
    assert_eq!(&messages[0].body[..], b"lazy-body-100");
}

#[test]
fn lazy_topic_stats_count_the_indexed_length() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-stats-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..4 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    let stats = store.topic_stats();
    let (_, count, _) = stats
        .iter()
        .find(|(name, _, _)| name == "lazy-topic")
        .expect("lazy topic in stats");
    assert_eq!(*count, 4, "count comes from the CQ length");
}

#[test]
fn lazy_retention_is_explicitly_skipped() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-retention-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..5 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    let dropped = store
        .retain(2, 0, 0)
        .expect("retention must not fail in lazy mode");
    assert_eq!(dropped, 3, "only the max-messages limit is enforced");
    assert_eq!(store.max_offset("lazy-topic", 0), 5);
    let (messages, start, end) = store.read("lazy-topic", 0, 0, 10).expect("read");
    assert_eq!((start, end), (3, 5));
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].queue_offset, 3);
    assert_eq!(messages[1].queue_offset, 4);
}

#[test]
fn lazy_retention_survives_a_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-retention-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..5 {
            store.append(message(seq)).expect("append");
        }
    }
    {
        let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
        assert_eq!(store.retain(2, 0, 0).expect("retain"), 3);
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy reopen");
    assert_eq!(store.max_offset("lazy-topic", 0), 5);
    let (messages, start, _) = store.read("lazy-topic", 0, 0, 10).expect("read");
    assert_eq!(start, 3);
    assert_eq!(messages.len(), 2);
}

#[test]
fn lazy_trim_uses_the_cq_head() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-trim-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let segment_bytes = 400u64;
    {
        let store = BrokerStore::open_sharded_with_group_segment_opts_format(
            &dir,
            1,
            4,
            false,
            segment_bytes,
            true,
            true,
            false,
            mq_store::RecordFormat::MqRust,
        )
        .expect("open store");
        for seq in 0..9 {
            store.append(message(seq)).expect("append");
        }
    }
    let segments_before = std::fs::read_dir(dir.join("commitlog-0"))
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().is_file())
        .count();
    assert!(segments_before > 1, "need several commitlog segments");

    let store = BrokerStore::open_lazy_with_options(
        &dir,
        1,
        4,
        false,
        segment_bytes,
        true,
        true,
        false,
        mq_store::RecordFormat::MqRust,
    )
    .expect("lazy open");
    let dropped = store.retain(1, 0, 0).expect("retain");
    assert_eq!(dropped, 8);
    let freed = store.trim_commitlogs();
    assert!(freed > 0, "lazy trim must delete obsolete segments");
    let segments_after = std::fs::read_dir(dir.join("commitlog-0"))
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.path().is_file())
        .count();
    assert!(segments_after < segments_before);
}

#[test]
fn lazy_message_by_id_builds_the_map_on_demand() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-idmap-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..3 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    let found = store.message_by_id("lazy-2").expect("lazy id lookup");
    assert_eq!(&found.body[..], b"lazy-body-2");
}

#[test]
fn lazy_retention_honours_bytes_and_age() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-bytes-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..5 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    // Each body is 11 bytes; keeping 25 bytes leaves two messages.
    let dropped = store.retain(0, 25, 0).expect("retain by bytes");
    assert_eq!(dropped, 3);
    assert_eq!(store.max_offset("lazy-topic", 0), 5);
    let (messages, start, _) = store.read("lazy-topic", 0, 0, 10).expect("read");
    assert_eq!(start, 3);
    assert_eq!(messages.len(), 2);
}

#[test]
fn lazy_retention_drops_messages_older_than_the_age_limit() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-age-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let old = mq_common::now_ms() - 120_000;
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..3 {
            let mut msg = message(seq);
            msg.born_timestamp = old;
            msg.store_timestamp = old;
            store.append(msg).expect("append old");
        }
        for seq in 3..5 {
            store.append(message(seq)).expect("append fresh");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    let dropped = store.retain(0, 0, 30_000).expect("retain by age");
    assert_eq!(dropped, 3);
    assert_eq!(store.max_offset("lazy-topic", 0), 5);
    let (messages, start, _) = store.read("lazy-topic", 0, 0, 10).expect("read");
    assert_eq!(start, 3);
    assert_eq!(messages.len(), 2);
}

#[test]
fn lazy_topic_stats_report_indexed_bytes() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-stats-bytes-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..3 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    // Building the on-demand index lets the byte count be reported.
    assert!(store.message_by_id("lazy-0").is_some());
    let stats = store.topic_stats();
    let (_, count, bytes) = stats
        .iter()
        .find(|(name, _, _)| name == "lazy-topic")
        .expect("lazy topic in stats");
    assert_eq!(*count, 3);
    assert_eq!(*bytes, 33, "three 11-byte bodies");
}

#[test]
fn lazy_open_keeps_committed_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-offsets-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..3 {
            store.append(message(seq)).expect("append");
        }
        store.update_offset("lazy-group", "lazy-topic", 0, 3);
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    assert_eq!(
        store.query_offset("lazy-group", "lazy-topic", 0),
        3,
        "committed offsets must survive a lazy open"
    );
}

#[test]
fn lazy_index_queries_scan_on_demand() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-lazy-scan-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 1).expect("open store");
        for seq in 0..3 {
            store.append(message(seq)).expect("append");
        }
    }
    let store = BrokerStore::open_lazy(&dir, 1, 4).expect("lazy open");
    let by_time = store.query_by_time(0, i64::MAX, 10).expect("query by time");
    assert_eq!(by_time.len(), 3, "messages: {by_time:?}");

    let missing = store
        .query_by_key("lazy-topic", "no-such-key", 10)
        .expect("query by key");
    assert!(missing.is_empty(), "unexpected: {missing:?}");
}
