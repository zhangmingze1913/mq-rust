//! Tiered cold-read fallback: a message missing from local commitlog is served
//! from the offloaded tiered segment.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(body: &str) -> StoredMessage {
    StoredMessage {
        msg_id: "tiered-read-1".into(),
        topic: "tiered-read-topic".into(),
        queue_id: 0,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: mq_common::now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 0,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port: 0,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: Bytes::from(body.to_string().into_bytes()),
        properties: String::new(),
    }
}

#[test]
fn serves_missing_local_segment_from_tiered() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-tiered-read-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
        store.append(message("cold-body")).unwrap();
    }

    // Copy every local commitlog segment into <store>/tiered and remove it.
    let tiered = dir.join("tiered");
    std::fs::create_dir_all(&tiered).unwrap();
    for entry in std::fs::read_dir(&dir).unwrap().flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let shard = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix("commitlog-"))
            .and_then(|shard| shard.parse::<u32>().ok());
        let Some(shard) = shard else {
            continue;
        };
        for file in std::fs::read_dir(&path).unwrap().flatten() {
            let file_path = file.path();
            if !file_path.is_file() {
                continue;
            }
            let name = file_path.file_name().unwrap().to_string_lossy().to_string();
            std::fs::copy(&file_path, tiered.join(format!("commitlog-{shard}-{name}"))).unwrap();
            std::fs::remove_file(&file_path).unwrap();
        }
    }

    let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
    let (messages, _, _) = store.read("tiered-read-topic", 0, 0, 10).unwrap();
    assert_eq!(messages.len(), 1, "messages: {messages:?}");
    assert_eq!(messages[0].body.as_ref(), b"cold-body");
    assert_eq!(messages[0].msg_id, "tiered-read-1");
}
