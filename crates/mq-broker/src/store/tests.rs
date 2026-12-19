use super::*;
use bytes::Bytes;

static ASYNC_INDEX_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn async_index_log_queue_applies_backpressure() {
    let _guard = ASYNC_INDEX_TEST_LOCK.lock().unwrap();
    std::env::set_var("MQ_INDEX_LOG_DELAY_MS", "20");
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-async-bp-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open_sharded_with_group_segment_opts(
        &dir,
        8,
        1,
        false,
        64 * 1024 * 1024,
        true,
        true,
        true,
    )
    .unwrap();
    for i in 0..300 {
        let mut msg = sample("async-bp", 0);
        msg.msg_id = format!("BP{i}");
        store.append_batch(vec![msg]).unwrap();
    }
    let pending = index_log_pending();
    assert!(pending > 0, "queue should hold entries, pending={pending}");
    for _ in 0..200 {
        if index_log_pending() == 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(index_log_pending(), 0, "queue should drain");
    drop(store);
    std::env::remove_var("MQ_INDEX_LOG_DELAY_MS");
    let _ = std::fs::remove_dir_all(&dir);
}

fn sample(topic: &str, queue_id: i32) -> StoredMessage {
    StoredMessage {
        msg_id: "00112233445566778899AABBCCDDEEFF".into(),
        topic: topic.into(),
        queue_id,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: 1,
        born_host: [127, 0, 0, 1],
        born_port: 0,
        store_timestamp: 1,
        store_host: [127, 0, 0, 1],
        store_port: 10921,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from_static(b"hello"),
        properties: String::new(),
    }
}

#[test]
fn concurrent_appends_keep_cq_in_offset_order() {
    use std::sync::{Arc, Barrier};

    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-concurrent-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let threads = 8usize;
    let per_thread = 300usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for thread in 0..threads {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            for i in 0..per_thread {
                let mut msg = sample("cq-concurrent", 0);
                msg.msg_id = format!("CQCONC-{thread}-{i}");
                msg.body = Bytes::from(format!("body-{thread}-{i}"));
                store.append(msg).unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    let total = (threads * per_thread) as i64;
    assert_eq!(store.max_offset("cq-concurrent", 0), total);
    let (messages, _, _) = store.read("cq-concurrent", 0, 0, total as usize).unwrap();
    assert_eq!(messages.len(), total as usize, "CQ must keep every append");
    for (index, message) in messages.iter().enumerate() {
        assert_eq!(message.queue_offset, index as i64);
    }
    let cq_map = store.cq.read().unwrap();
    let cq = cq_map
        .get("cq-concurrent")
        .and_then(|queues| queues.get(&0))
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(cq.len(), total as u64, "CQ length must match the queue");
}

#[test]
fn broadcast_consumer_model_is_tracked_per_group() {
    let store = BrokerStore::new(1);
    assert!(!store.is_broadcast_consumer("g1"));
    store.register_consumer_model("g1", "BROADCASTING");
    assert!(store.is_broadcast_consumer("g1"));
    store.register_consumer_model("g2", "CLUSTERING");
    assert!(!store.is_broadcast_consumer("g2"));
}

#[test]
fn sync_flush_mode_persists_before_ack() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-syncflush-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        store.set_sync_flush(true);
        assert!(store.sync_flush());
        let mut msg = sample("orders", 0);
        msg.msg_id = "SYNC-1".into();
        store.append(msg).unwrap();
    }
    let store = BrokerStore::open(&dir, 1).unwrap();
    assert!(store.find_by_msg_id("SYNC-1").is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sync_flushes_consume_queue_and_index() {
    // R575: SYNC flush used to fsync commitlog-family logs only. The
    // ConsumeQueue and IndexFile (mmap) must be forced too, otherwise an
    // acknowledged SYNC send can lose its dispatch data on power loss.
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-sync-cq-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    store.set_sync_flush(true);
    let mut msg = sample("syncq", 0);
    msg.msg_id = "SYNC-CQ-1".into();
    store.append(msg).unwrap();
    store.sync().unwrap();

    let cq = dir
        .join("cq")
        .join("syncq")
        .join("0")
        .join("00000000000000000000");
    assert!(cq.exists(), "consume queue file missing at {cq:?}");
    assert!(
        std::fs::metadata(&cq).unwrap().len() >= 20,
        "consume queue entry not persisted"
    );
    let index = dir.join("indexfile");
    assert!(index.exists(), "index file missing at {index:?}");
    assert!(std::fs::metadata(&index).unwrap().len() > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn index_file_supports_key_and_time_queries_across_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-indexfile-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut msg = sample("orders", 0);
        msg.msg_id = "KEY-1".into();
        msg.born_timestamp = 1_000;
        msg.properties = "KEYS\u{1}K1 K2\u{2}".into();
        store.append(msg).unwrap();
        let mut other = sample("orders", 0);
        other.msg_id = "KEY-2".into();
        other.born_timestamp = 2_000;
        other.properties = "KEYS\u{1}K2\u{2}".into();
        store.append(other).unwrap();
    }
    let store = BrokerStore::open(&dir, 1).unwrap();
    let by_key = store.query_by_key("orders", "K1", 10).unwrap();
    assert_eq!(by_key.len(), 1);
    assert_eq!(by_key[0].msg_id, "KEY-1");
    let by_time = store.query_by_time(1_000, 1_500, 10).unwrap();
    assert!(by_time.iter().any(|msg| msg.msg_id == "KEY-1"));
    assert!(!by_time.iter().any(|msg| msg.msg_id == "KEY-2"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn message_index_survives_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-index-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut msg = sample("orders", 0);
        msg.msg_id = "IDX-MSG".into();
        store.append(msg).unwrap();
    }
    let store = BrokerStore::open(&dir, 1).unwrap();
    let found = store.find_by_msg_id("IDX-MSG").expect("index hit");
    assert_eq!(found.msg_id, "IDX-MSG");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consume_queue_persists_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    let mut a = sample("orders", 0);
    a.msg_id = "CQ-A".into();
    store.append(a).unwrap();
    let mut b = sample("orders", 0);
    b.msg_id = "CQ-B".into();
    store.append(b).unwrap();
    drop(store);

    let store = BrokerStore::open(&dir, 1).unwrap();
    let mut c = sample("orders", 0);
    c.msg_id = "CQ-C".into();
    store.append(c).unwrap();
    let mut cq = ConsumeQueue::open(
        dir.join("cq")
            .join("orders")
            .join("0")
            .join("00000000000000000000"),
    )
    .unwrap();
    assert_eq!(cq.len(), 3);
    let entries = cq.read(0, 10).unwrap();
    assert_eq!(entries.len(), 3);
    let (msgs, start, len) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (0, 3, 3));
    for (i, msg) in msgs.iter().enumerate() {
        assert_eq!(msg.queue_offset, i as i64);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consume_queue_multi_shard_read() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-shard-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open_sharded(&dir, 4, 2).unwrap();
    let mut a = sample("orders", 1);
    a.msg_id = "CQ-S1".into();
    store.append(a).unwrap();
    let mut b = sample("orders", 3);
    b.msg_id = "CQ-S3".into();
    store.append(b).unwrap();
    let (one, _, len1) = store.read("orders", 1, 0, 10).unwrap();
    let (three, _, len3) = store.read("orders", 3, 0, 10).unwrap();
    assert_eq!((len1, one.len()), (1, 1));
    assert_eq!((len3, three.len()), (1, 1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn consume_queue_repair_on_open() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-repair-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        for i in 0..2 {
            let mut msg = sample("orders", 0);
            msg.msg_id = format!("REPAIR-{i}");
            store.append(msg).unwrap();
        }
    }
    let path = dir
        .join("cq")
        .join("orders")
        .join("0")
        .join("00000000000000000000");
    {
        let mut cq = ConsumeQueue::open(&path).unwrap();
        cq.append(CqEntry {
            commitlog_offset: 0,
            msg_size: 1,
            tag_hash: 0,
        })
        .unwrap();
        assert_eq!(cq.len(), 3);
    }
    let store = BrokerStore::open(&dir, 1).unwrap();
    let (msgs, _, len) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!(len, 2);
    assert_eq!(msgs.len(), 2);
    let cq = ConsumeQueue::open(&path).unwrap();
    assert_eq!(cq.len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_advances_base_offset() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retain-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    for i in 0..10 {
        let mut msg = sample("orders", 0);
        msg.msg_id = format!("RET-{i}");
        store.append(msg).unwrap();
    }
    assert_eq!(store.retain(5, 0, 0).unwrap(), 5);
    assert_eq!(store.retained_dropped(), 5);
    assert_eq!(store.min_offset("orders", 0), 5);
    let (msgs, start, len) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (5, 10, 5));
    assert_eq!(msgs[0].queue_offset, 5);
    assert_eq!(msgs[4].queue_offset, 9);
    let cq_path = dir
        .join("cq")
        .join("orders")
        .join("0")
        .join("00000000000000000000");
    let cq = ConsumeQueue::open(cq_path).unwrap();
    assert_eq!(cq.len(), 5);
    assert!(store.find_by_msg_id("RET-0").is_none());
    assert!(store.find_by_msg_id("RET-9").is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_by_bytes() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retain-bytes-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    for i in 0..10 {
        let mut msg = sample("bytes", 0);
        msg.msg_id = format!("BYTES-{i}");
        msg.body = bytes::Bytes::from_static(b"12345");
        store.append(msg).unwrap();
    }
    assert_eq!(store.retain(0, 15, 0).unwrap(), 7);
    assert_eq!(store.retained_dropped(), 7);
    let (msgs, start, len) = store.read("bytes", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (7, 10, 3));
    assert_eq!(store.min_offset("bytes", 0), 7);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_by_age() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retain-age-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    for i in 0..10 {
        let mut msg = sample("age", 0);
        msg.msg_id = format!("AGE-{i}");
        if i >= 7 {
            msg.born_timestamp = mq_common::now_ms();
        }
        store.append(msg).unwrap();
    }
    assert_eq!(store.retain(0, 0, 1000).unwrap(), 7);
    assert_eq!(store.retained_dropped(), 7);
    let (msgs, start, len) = store.read("age", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (7, 10, 3));
    assert_eq!(store.min_offset("age", 0), 7);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_drops_cq_segments_when_aligned() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retain-seg-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    store.set_cq_segment_entries(4);
    for i in 0..10 {
        let mut msg = sample("segret", 0);
        msg.msg_id = format!("SEGRET-{i}");
        store.append(msg).unwrap();
    }
    assert_eq!(store.retain(6, 0, 0).unwrap(), 4);
    let (msgs, start, len) = store.read("segret", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (4, 10, 6));
    assert_eq!(msgs[0].queue_offset, 4);
    assert_eq!(msgs[5].queue_offset, 9);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn admin_meta_survives_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-admin-meta-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    store.create_topic("EMPTY_TOPIC");
    store.create_subscription_group("empty_group");
    drop(store);
    let reopened = BrokerStore::open(&dir, 1).unwrap();
    assert!(reopened.topic_names().iter().any(|t| t == "EMPTY_TOPIC"));
    assert!(reopened
        .subscription_groups()
        .iter()
        .any(|g| g == "empty_group"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reopen_preserves_physical_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-physical-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    let mut expected = Vec::new();
    for i in 0..5 {
        let mut msg = sample("phys", 0);
        msg.msg_id = format!("PHYS-{i}");
        expected.push(store.append(msg).unwrap().physical_offset);
    }
    drop(store);
    let reopened = BrokerStore::open(&dir, 1).unwrap();
    let (messages, _, _) = reopened.read("phys", 0, 0, 10).unwrap();
    let offsets: Vec<_> = messages.iter().map(|m| m.physical_offset).collect();
    assert_eq!(offsets, expected);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn batch_append_persists_physical_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-batch-physical-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 1).unwrap();
    let mut batch = Vec::new();
    for i in 0..4 {
        let mut msg = sample("batchphys", 0);
        msg.msg_id = format!("BATCH-PHYS-{i}");
        batch.push(msg);
    }
    let persisted = store.append_batch(batch).unwrap();
    let offsets: Vec<i64> = persisted.iter().map(|m| m.physical_offset).collect();
    assert!(
        offsets.iter().all(|offset| *offset >= 0),
        "batch offsets must be stamped: {offsets:?}"
    );
    assert!(
        offsets.windows(2).all(|pair| pair[0] < pair[1]),
        "batch offsets must increase: {offsets:?}"
    );
    drop(store);
    let reopened = BrokerStore::open(&dir, 1).unwrap();
    let (messages, _, _) = reopened.read("batchphys", 0, 0, 10).unwrap();
    let recovered: Vec<i64> = messages.iter().map(|m| m.physical_offset).collect();
    assert_eq!(recovered, offsets);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn timestamp_queries_and_physical_lookup() {
    let store = BrokerStore::new(1);
    for (index, timestamp) in [1_000i64, 2_000, 3_000].iter().enumerate() {
        let mut msg = sample("tsq", 0);
        msg.msg_id = format!("TSQ-{index}");
        msg.store_timestamp = *timestamp;
        store.append(msg).unwrap();
    }
    // GET_EARLIEST_MSG_STORETIME (32)
    assert_eq!(store.earliest_store_time("tsq", 0), 1_000);
    assert_eq!(store.earliest_store_time("missing", 0), -1);
    // SEARCH_OFFSET_BY_TIMESTAMP (29)
    assert_eq!(store.offset_by_timestamp("tsq", 0, 500), 0);
    assert_eq!(store.offset_by_timestamp("tsq", 0, 1_000), 0);
    assert_eq!(store.offset_by_timestamp("tsq", 0, 2_000), 1);
    assert_eq!(store.offset_by_timestamp("tsq", 0, 2_500), 2);
    assert_eq!(store.offset_by_timestamp("tsq", 0, 9_000), 3);
    // Negative timestamps mean "current max offset".
    assert_eq!(store.offset_by_timestamp("tsq", 0, -1), 3);
    assert_eq!(store.offset_by_timestamp("missing", 0, 100), 0);

    // VIEW_MESSAGE_BY_ID (33) resolves a physical offset.
    let by_msg_id = store.find_by_msg_id("TSQ-1").unwrap();
    let by_physical = store.find_by_physical(by_msg_id.physical_offset).unwrap();
    assert_eq!(by_physical.msg_id, "TSQ-1");
    assert!(store.find_by_physical(-42).is_none());
}

#[test]
fn rocketmq_format_uses_index_directory() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-rocketmq-index-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open_sharded_with_group_segment_opts_format(
        &dir,
        1,
        1,
        false,
        1024 * 1024,
        true,
        true,
        false,
        mq_store::RecordFormat::RocketMq,
    )
    .unwrap();
    let mut msg = sample("idx", 0);
    msg.msg_id = "RIDX-1".into();
    store.append(msg).unwrap();
    store.sync().unwrap();
    assert!(
        dir.join("index").join("00000000000000000000").exists(),
        "RocketMQ keeps index files under index/"
    );
    assert!(!dir.join("indexfile").exists());
    assert!(
        dir.join("cq")
            .join("idx")
            .join("0")
            .join("00000000000000000000")
            .exists(),
        "CQ uses byte-offset naming"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rocketmq_format_migrates_legacy_index_file() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-index-migrate-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        let mut msg = sample("idx", 0);
        msg.msg_id = "LEGACY-IDX-1".into();
        store.append(msg).unwrap();
        store.sync().unwrap();
    }
    assert!(dir.join("indexfile").exists());
    let store = BrokerStore::open_sharded_with_group_segment_opts_format(
        &dir,
        1,
        1,
        false,
        1024 * 1024,
        true,
        true,
        false,
        mq_store::RecordFormat::RocketMq,
    )
    .unwrap();
    assert!(dir.join("index").join("00000000000000000000").exists());
    assert!(!dir.join("indexfile").exists());
    // NOTE: switching --commitlog-format on an existing store does not
    // convert the commitlog records (MQR1 vs RocketMQ framing), so message
    // recovery across the switch needs the migration tool planned for M3.5.
    // Only the index-file relocation is asserted here.
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn replica_resumes_from_announced_position() {
    use std::io::Read;
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-replica-resume-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let mut offsets = Vec::new();
    for seq in 0..5 {
        let mut msg = sample("replay", 0);
        msg.msg_id = format!("replay-{seq}");
        offsets.push(store.append(msg).unwrap().physical_offset);
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = Arc::clone(&store);
    let handle = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        serving.add_replica(stream);
    });
    let mut client = std::net::TcpStream::connect(addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    // Announce the third message's offset: replay must start there.
    std::io::Write::write_all(&mut client, &(offsets[2] as u64).to_be_bytes()).unwrap();
    let mut ids = Vec::new();
    loop {
        let mut len = [0u8; 4];
        if client.read_exact(&mut len).is_err() {
            break;
        }
        let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
        if client.read_exact(&mut payload).is_err() {
            break;
        }
        let (msg, _) = mq_protocol::message::StoredMessage::decode(&payload).unwrap();
        ids.push(msg.msg_id);
    }
    assert_eq!(
        ids,
        vec![
            "replay-2".to_string(),
            "replay-3".to_string(),
            "replay-4".to_string()
        ],
        "master replays only messages at/after the announced offset"
    );
    drop(client);
    let _ = handle.join();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn quorum_tracks_acked_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-replica-quorum-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    store.set_sync_replicate(true, 2_000);
    store.set_replica_quorum(1);
    store
        .replica_ack_slots
        .lock()
        .unwrap()
        .push(Arc::new(AtomicI64::new(0)));
    let acked = Arc::clone(&store);
    let mut first = sample("quorum", 0);
    first.msg_id = "quorum-0".into();
    assert!(store.append(first).is_ok(), "offset 0 needs no ack");
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        // No ack frame is sent: a covering offset alone must satisfy quorum.
        acked.replica_ack_slots.lock().unwrap()[0].store(i64::MAX, Ordering::Relaxed);
    });
    let mut msg = sample("quorum", 0);
    msg.msg_id = "quorum-1".into();
    assert!(store.append(msg).is_ok(), "covered offset satisfies quorum");
    assert_eq!(store.acked_replicas(i64::MAX), 1);

    // Quorum 2 cannot be met by one replica, so the append must time out.
    store.set_sync_replicate(true, 100);
    store.set_replica_quorum(2);
    let mut msg = sample("quorum", 0);
    msg.msg_id = "quorum-2".into();
    assert!(
        store.append(msg).is_err(),
        "quorum above the attached replica count times out"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retention_trims_commitlog_and_persists_base() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retain-trim-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open_sharded_with_group_segment(&dir, 1, 1, false, 64).unwrap();
    let mut physical = Vec::new();
    for i in 0..10 {
        let mut msg = sample("trim", 0);
        msg.msg_id = format!("TRIM-{i}");
        physical.push(store.append(msg).unwrap().physical_offset);
    }
    let before = store.commitlog_bytes();
    assert_eq!(store.retain(5, 0, 0).unwrap(), 5);
    assert!(store.commitlog_bytes() < before);
    drop(store);
    let reopened = BrokerStore::open_sharded_with_group_segment(&dir, 1, 1, false, 64).unwrap();
    assert_eq!(reopened.min_offset("trim", 0), 5);
    let (msgs, start, len) = reopened.read("trim", 0, 0, 10).unwrap();
    assert_eq!((start, len, msgs.len()), (5, 10, 5));
    assert_eq!(msgs[0].queue_offset, 5);
    let offsets: Vec<_> = msgs.iter().map(|m| m.physical_offset).collect();
    assert_eq!(offsets, physical[5..]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn concurrent_appends_are_consistent() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-concurrent-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = Arc::new(BrokerStore::open(&dir, 8).unwrap());
    let mut handles = Vec::new();
    for t in 0..8i32 {
        let store = Arc::clone(&store);
        handles.push(std::thread::spawn(move || {
            for i in 0..100 {
                let mut msg = sample("conc", t);
                msg.msg_id = format!("T{t}-{i}");
                store.append(msg).unwrap();
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
    assert_eq!(store.append_count.load(Ordering::Relaxed), 800);
    for q in 0..8i32 {
        let (msgs, start, len) = store.read("conc", q, 0, 1000).unwrap();
        assert_eq!((start, len, msgs.len()), (0, 100, 100));
        for (i, msg) in msgs.iter().enumerate() {
            assert_eq!(msg.queue_offset, i as i64);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn append_and_read_offsets() {
    let store = BrokerStore::new(8);
    let mut a = sample("orders", 1);
    a.msg_id = "A".into();
    let mut b = sample("orders", 1);
    b.msg_id = "B".into();
    let a = store.append(a).unwrap();
    let b = store.append(b).unwrap();
    assert_eq!(a.queue_offset, 0);
    assert_eq!(b.queue_offset, 1);
    let (msgs, next, max) = store.read("orders", 1, 0, 10).unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(next, 0);
    assert_eq!(max, 2);
}

#[test]
fn metadata_logs_compact_on_open() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-compact-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        for i in 0..50 {
            store.update_offset("g1", "orders", 0, i);
        }
    }
    let segment = dir.join("offsets").join("00000000000000000000");
    let before = std::fs::metadata(&segment).unwrap().len();
    let store = BrokerStore::open(&dir, 1).unwrap();
    let after = std::fs::metadata(&segment).unwrap().len();
    assert!(after < before, "offsets not compacted: {before} -> {after}");
    assert_eq!(store.query_offset("g1", "orders", 0), 49);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn offsets_survive_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-offsets-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        store.update_offset("g1", "orders", 0, 5);
    }
    let store = BrokerStore::open(&dir, 1).unwrap();
    assert_eq!(store.query_offset("g1", "orders", 0), 5);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn offsets_are_per_group() {
    let store = BrokerStore::new(8);
    store.update_offset("g1", "orders", 0, 5);
    assert_eq!(store.query_offset("g1", "orders", 0), 5);
    assert_eq!(store.query_offset("g2", "orders", 0), 0);
}

#[test]
fn uncommitted_offset_is_distinguishable_from_zero() {
    let store = BrokerStore::new(8);
    // Never committed: the Remoting handler must answer QUERY_NOT_FOUND (22)
    // rather than SUCCESS+0, otherwise new consumers replay history.
    assert_eq!(store.try_query_offset("fresh", "orders", 0), None);
    store.update_offset("committed", "orders", 0, 0);
    assert_eq!(store.try_query_offset("committed", "orders", 0), Some(0));
    store.update_offset("committed", "orders", 0, 7);
    assert_eq!(store.try_query_offset("committed", "orders", 0), Some(7));
    assert_eq!(store.try_query_offset("committed", "orders", 1), None);
}

#[test]
fn exact_commitlog_compaction_keeps_survivors_readable() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-compact-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open(&dir, 8).unwrap();
    for index in 0..4 {
        let mut msg = sample("compact", 0);
        msg.msg_id = format!("c{index}");
        store.append(msg).unwrap();
    }
    store.retain(1, 0, 0).unwrap();
    store.compact_commitlogs_exact().unwrap();
    store.repair_cq_force().unwrap();
    let (msgs, _, _) = store.read("compact", 0, 0, 10).unwrap();
    assert_eq!(msgs.len(), 1);
    let path = dir.join("commitlog-0").join("00000000000000000000");
    assert!(std::fs::metadata(path).unwrap().len() < 4096);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn group_writer_commitlog_compaction_keeps_survivors() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-compact-group-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = BrokerStore::open_sharded_with_group(&dir, 8, 1, true).unwrap();
    for index in 0..4 {
        let mut msg = sample("compactg", 0);
        msg.msg_id = format!("g{index}");
        store.append(msg).unwrap();
    }
    store.retain(1, 0, 0).unwrap();
    store.compact_now().unwrap();
    let (msgs, _, _) = store.read("compactg", 0, 0, 10).unwrap();
    assert_eq!(msgs.len(), 1);
    let path = dir.join("commitlog-0").join("00000000000000000000");
    assert!(std::fs::metadata(path).unwrap().len() < 4096);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn duplicate_msg_id_is_idempotent_after_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-reopen-dedup-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        store.append(sample("orders", 0)).unwrap();
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    store.append(sample("orders", 0)).unwrap();
    let (msgs, _, max) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(max, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn duplicate_msg_id_is_idempotent() {
    let store = BrokerStore::new(8);
    let a = store.append(sample("orders", 0)).unwrap();
    let b = store.append(sample("orders", 0)).unwrap();
    assert_eq!(a.queue_offset, b.queue_offset);
    let (msgs, _, max) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(max, 1);
}

#[test]
fn consumer_registry_tracks_unregister() {
    let store = BrokerStore::new(8);
    store.register_consumer("g", "client-1");
    store.register_consumer("g", "client-2");
    assert_eq!(store.consumer_ids("g").len(), 2);
    store.unregister_client("client-1");
    assert_eq!(store.consumer_ids("g"), vec!["client-2".to_string()]);
}

#[test]
fn persistent_store_reopens_and_replays_binary_records() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-persist-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        store.append(sample("orders", 1)).unwrap();
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    let (msgs, _, max) = store.read("orders", 1, 0, 10).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(max, 1);
    assert_eq!(&msgs[0].body[..], b"hello");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delay_wal_survives_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-delay-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let due = mq_common::now_ms() + 60_000;
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        store.schedule_delay(sample("orders", 1), due);
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    let due_msgs = store.due_delayed(due + 1);
    assert_eq!(due_msgs.len(), 1);
    assert_eq!(due_msgs[0].topic, "orders");
    assert!(store.due_delayed(due + 2).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn retry_counts_survive_reopen() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-retry-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        assert_eq!(store.next_retry_times("origin-1", 0), 1);
        assert_eq!(store.next_retry_times("origin-1", 0), 2);
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    assert_eq!(store.next_retry_times("origin-1", 0), 3);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn half_wal_survives_reopen_and_expires() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-half-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let msg = sample("orders", 0);
    let tx_id = msg.msg_id.clone();
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        store.prepare_half(msg).unwrap();
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    assert!(store.find_half(&tx_id, &tx_id).is_some());
    let expired = store.expire_half(0);
    assert_eq!(expired, vec![tx_id]);
    let (msgs, _, _) = store.read("orders", 0, 0, 10).unwrap();
    assert!(msgs.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn async_index_log_recovers_after_restart() {
    let _guard = ASYNC_INDEX_TEST_LOCK.lock().unwrap();
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-async-index-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open_sharded_with_group_segment_opts(
        &dir,
        8,
        1,
        false,
        64 * 1024 * 1024,
        true,
        true,
        true,
    )
    .unwrap();
    let mut first = sample("async-recover", 0);
    first.msg_id = "ASYNC1".into();
    let mut second = sample("async-recover", 0);
    second.msg_id = "ASYNC2".into();
    let out = store.append_batch(vec![first, second]).unwrap();
    assert_eq!(out.len(), 2);
    drop(store);
    std::thread::sleep(std::time::Duration::from_millis(200));
    let reopened = BrokerStore::open_sharded_with_group_segment_opts(
        &dir,
        8,
        1,
        false,
        64 * 1024 * 1024,
        true,
        true,
        false,
    )
    .unwrap();
    for id in ["ASYNC1", "ASYNC2"] {
        let msg = reopened.message_by_id(id).expect("message recovered");
        assert_eq!(msg.msg_id, id);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn coalesced_batches_return_per_batch_results() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-coalesce-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let path = dir.join("commitlog");
    let mut log = CommitLog::open_with_segment(&path, 64 * 1024).unwrap();
    let (tx1, rx1) = std::sync::mpsc::sync_channel(1);
    let (tx2, rx2) = std::sync::mpsc::sync_channel(1);
    let mut first = vec![sample("coalesce", 0), sample("coalesce", 0)];
    first[0].msg_id = "C1".into();
    first[1].msg_id = "C2".into();
    let mut second = vec![sample("coalesce", 0)];
    second[0].msg_id = "C3".into();
    append_batches(&mut log, vec![(first, tx1), (second, tx2)]);
    let first = rx1.recv().unwrap();
    let second = rx2.recv().unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(second.len(), 1);
    assert!(
        first[0].as_ref().unwrap().0.physical_offset < first[1].as_ref().unwrap().0.physical_offset
    );
    assert!(
        first[1].as_ref().unwrap().0.physical_offset
            < second[0].as_ref().unwrap().0.physical_offset
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn half_message_is_written_to_internal_topic_and_committed_to_original() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-half-topic-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = BrokerStore::open(&dir, 8).unwrap();
    let mut msg = sample("orders", 0);
    msg.msg_id = "HALF-TOPIC-1".into();
    let tx = msg.msg_id.clone();
    store.prepare_half(msg).unwrap();
    let (half, _, _) = store.read(mq_txn::HALF_TOPIC, 0, 0, 10).unwrap();
    assert_eq!(half.len(), 1);
    assert_eq!(
        mq_protocol::message::property_value(&half[0].properties, "REAL_TOPIC").as_deref(),
        Some("orders")
    );
    let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
    assert!(visible.is_empty());
    store.commit_half(&tx, &tx).unwrap();
    let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(store.op_count(), 1);
    assert!(store.is_op_done("HALF-TOPIC-1"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn committed_half_survives_reopen_without_duplicate() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-half-commit-reopen-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        let mut msg = sample("orders", 0);
        msg.msg_id = "HALF-REOPEN-1".into();
        let tx = msg.msg_id.clone();
        store.prepare_half(msg).unwrap();
        store.commit_half(&tx, &tx).unwrap();
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    let (visible, _, _) = store.read("orders", 0, 0, 10).unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].msg_id, "HALF-REOPEN-1");
    assert!(store.is_op_done("HALF-REOPEN-1"));
    assert_eq!(store.pending_half_count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn op_log_records_commit_and_rollback() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-op-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 8).unwrap();
        let mut commit = sample("orders", 0);
        commit.msg_id = "OP-COMMIT".into();
        let tx = commit.msg_id.clone();
        store.prepare_half(commit).unwrap();
        store.commit_half(&tx, &tx).unwrap();

        let mut rollback = sample("orders", 0);
        rollback.msg_id = "OP-ROLLBACK".into();
        let tx = rollback.msg_id.clone();
        store.prepare_half(rollback).unwrap();
        assert!(store.rollback_half(&tx, &tx));
        assert_eq!(store.op_count(), 2);
        assert_eq!(store.op_topic_count(), 2);
    }
    let store = BrokerStore::open(&dir, 8).unwrap();
    assert_eq!(store.op_count(), 2);
    assert!(store.is_op_done("OP-COMMIT"));
    assert!(store.is_op_done("OP-ROLLBACK"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn index_log_records_roundtrip_binary_and_legacy_json() {
    let encoded = encode_index_record("0000000000000000000000000000ABCD", "TopicA", 2, 42);
    assert_eq!(encoded.first(), Some(&0x02));
    assert_eq!(
        decode_index_record(&encoded),
        Some((
            "0000000000000000000000000000ABCD".to_string(),
            "TopicA".to_string(),
            2,
            42
        ))
    );
    // Old stores hold the serde_json tuple; the reader must still accept it.
    let legacy = serde_json::to_vec(&("id-1", "TopicB", 3, 7)).unwrap();
    assert_eq!(
        decode_index_record(&legacy),
        Some(("id-1".to_string(), "TopicB".to_string(), 3, 7))
    );
    assert_eq!(decode_index_record(&[]), None);
}

#[test]
fn large_store_reopens_across_eight_shards_and_repairs_cq_tail() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-large-reopen-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let open = || {
        BrokerStore::open_sharded_with_group_segment_opts(
            &dir,
            4,
            8,
            false,
            64 * 1024 * 1024,
            true,
            true,
            true,
        )
        .unwrap()
    };
    let total = 5000usize;
    let per_queue = total / 4;
    {
        let store = open();
        for i in 0..total {
            let mut msg = sample("large-reopen", (i % 4) as i32);
            msg.msg_id = format!("LR{i}");
            store.append(msg).unwrap();
        }
    }
    // Simulate an unclean shutdown that lost the last CQ entries of queue 0;
    // the reopen path must append the missing tail instead of rewriting.
    {
        let store = open();
        let path = store.cq_path("large-reopen", 0).unwrap();
        let len = std::fs::metadata(&path).unwrap().len();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 5 * 20).unwrap();
    }
    let store = open();
    for queue_id in 0..4 {
        let (messages, _, len) = store
            .read("large-reopen", queue_id, 0, per_queue + 16)
            .unwrap();
        assert_eq!(len, per_queue as i64, "queue {queue_id} length");
        assert_eq!(messages.len(), per_queue, "queue {queue_id} messages");
        for (index, msg) in messages.iter().enumerate() {
            assert_eq!(msg.queue_offset, index as i64);
        }
    }
    let found = store.query_by_key("large-reopen", "LR4999", 8).unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].msg_id, "LR4999");
    let _ = std::fs::remove_dir_all(&dir);
}
#[test]
fn tags_code_matches_java_string_hash() {
    use super::tags_code;
    assert_eq!(tags_code(""), 0);
    assert_eq!(tags_code("TAGS\u{1}tagA\u{2}"), 3_552_231);
    assert_eq!(tags_code("TAGS\u{1}tagB\u{2}"), 3_552_232);
    assert_eq!(tags_code("KEYS\u{1}k\u{2}"), 0);
}

#[test]
fn topic_message_type_defaults_normal_and_persists() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-topic-type-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        assert_eq!(store.topic_message_type("type-topic"), "NORMAL");
        assert!(store.topic_accepts_message_type("type-topic", "NORMAL"));
        assert!(!store.topic_accepts_message_type("type-topic", "FIFO"));
        assert!(!store.topic_accepts_message_type("type-topic", "PRIORITY"));
        assert!(!store.topic_accepts_message_type("type-topic", "LITE"));
        store.set_topic_message_type("type-topic", "FIFO");
        assert!(store.topic_accepts_message_type("type-topic", "FIFO"));
        assert!(!store.topic_accepts_message_type("type-topic", "NORMAL"));
        store.set_topic_message_type("type-topic", "PRIORITY");
        assert!(store.topic_accepts_message_type("type-topic", "PRIORITY"));
        assert!(!store.topic_accepts_message_type("type-topic", "NORMAL"));
    }
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        assert_eq!(store.topic_message_type("type-topic"), "PRIORITY");
        store.set_topic_message_type("type-topic", "LITE");
        assert!(store.topic_accepts_message_type("type-topic", "LITE"));
        assert!(!store.topic_accepts_message_type("type-topic", "PRIORITY"));
        store.set_topic_message_type("type-topic", "");
        assert_eq!(store.topic_message_type("type-topic"), "NORMAL");
    }
    {
        let store = BrokerStore::open(&dir, 1).unwrap();
        assert_eq!(store.topic_message_type("type-topic"), "NORMAL");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
