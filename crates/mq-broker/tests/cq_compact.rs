//! CQ compaction drops dangling tail entries beyond the commitlog length.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::StoredMessage;

fn message(seq: usize) -> StoredMessage {
    StoredMessage {
        msg_id: format!("cq-compact-{seq}"),
        topic: "cq-compact-topic".into(),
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
        body: Bytes::from(format!("compact-{seq}").into_bytes()),
        properties: String::new(),
    }
}

fn cq_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    fn walk(path: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.is_file() {
                out.push(path);
            }
        }
    }
    walk(root, &mut out);
    out.retain(|path| {
        let text = path.to_string_lossy();
        text.contains("cq-compact-topic") && !text.contains("commitlog")
    });
    out
}

#[test]
fn compact_drops_dangling_tail() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-compact-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    {
        let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
        for seq in 0..2 {
            store.append(message(seq)).unwrap();
        }
    }

    // Append a dangling 20-byte CQ entry pointing far past the commitlog.
    let files = cq_files(&dir);
    assert!(!files.is_empty(), "consume queue files missing");
    let mut bogus = [0u8; 20];
    bogus[0..8].copy_from_slice(&(i64::MAX / 2).to_be_bytes());
    bogus[8..12].copy_from_slice(&1i32.to_be_bytes());
    {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&files[0])
            .unwrap();
        file.write_all(&bogus).unwrap();
        file.sync_all().unwrap();
    }

    let store = BrokerStore::open_lazy(&dir, 4, 1).unwrap();
    store.create_topic("cq-compact-topic");
    // Appending opens the lazy CQ (existing entries + the dangling one).
    store.append(message(2)).unwrap();
    let (before, after) = store.compact_cq_tail("cq-compact-topic", 0).unwrap();
    assert!(before >= 3, "before={before}");
    assert!(
        after >= 2 && after < before,
        "before={before} after={after}"
    );
    let (messages, _, _) = store.read("cq-compact-topic", 0, 0, 10).unwrap();
    assert_eq!(messages.len() as u64, after);
    assert_eq!(messages[0].body.as_ref(), b"compact-0");
}
