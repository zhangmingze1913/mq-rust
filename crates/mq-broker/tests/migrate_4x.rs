//! R650: import a 4.9.x CommitLog into an mq-rust store with `migrate-4x`.
use std::process::Command;

const MAGIC: u32 = mq_broker::commitlog4x::MESSAGE_MAGIC_CODE;
const FIXED: usize = 88;

fn encode_record(
    topic: &str,
    body: &[u8],
    properties: &str,
    queue_id: i32,
    queue_offset: i64,
) -> Vec<u8> {
    let topic = topic.as_bytes();
    let properties = properties.as_bytes();
    let total = FIXED + body.len() + 1 + topic.len() + 2 + properties.len();
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as i32).to_be_bytes());
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.extend_from_slice(&crc32fast::hash(body).to_be_bytes());
    out.extend_from_slice(&queue_id.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&queue_offset.to_be_bytes());
    out.extend_from_slice(&(total as i64 * 3).to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&1_700_000_000_000i64.to_be_bytes());
    out.extend_from_slice(&[127, 0, 0, 1]);
    out.extend_from_slice(&10911i32.to_be_bytes());
    out.extend_from_slice(&1_700_000_001_000i64.to_be_bytes());
    out.extend_from_slice(&[10, 0, 0, 1]);
    out.extend_from_slice(&10911i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&0i64.to_be_bytes());
    out.extend_from_slice(&(body.len() as i32).to_be_bytes());
    out.extend_from_slice(body);
    out.push(topic.len() as u8);
    out.extend_from_slice(topic);
    out.extend_from_slice(&(properties.len() as u16).to_be_bytes());
    out.extend_from_slice(properties);
    assert_eq!(out.len(), total);
    out
}

#[test]
fn migrate_4x_imports_a_commitlog_into_the_store() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-migrate-4x-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log_path = dir.join("00000000000000000000");
    let mut file = encode_record("legacy-topic", b"legacy-0", "TAGS\u{1}old\u{2}", 0, 0);
    file.extend_from_slice(&encode_record("legacy-topic", b"legacy-1", "", 0, 1));
    std::fs::write(&log_path, &file).unwrap();

    let dry = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&log_path)
        .arg("--dry-run")
        .output()
        .expect("run migrate-4x");
    assert!(
        dry.status.success(),
        "dry run stderr: {}",
        String::from_utf8_lossy(&dry.stderr)
    );
    let stdout = String::from_utf8_lossy(&dry.stdout);
    assert!(stdout.contains("parsed 2 records"), "stdout: {stdout}");
    assert!(stdout.contains("legacy-topic: 2"), "stdout: {stdout}");

    let store_root = dir.join("store");
    let imported = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&log_path)
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("1")
        .output()
        .expect("run migrate-4x import");
    assert!(
        imported.status.success(),
        "import stderr: {}",
        String::from_utf8_lossy(&imported.stderr)
    );
    assert!(String::from_utf8_lossy(&imported.stdout).contains("imported 2 records"));

    let store = mq_broker::store::BrokerStore::open(&store_root, 1).expect("open store");
    let (messages, _, _) = store.read("legacy-topic", 0, 0, 8).expect("read");
    assert_eq!(messages.len(), 2);
    assert_eq!(&messages[0].body[..], b"legacy-0");
    assert_eq!(&messages[1].body[..], b"legacy-1");
    assert!(messages[0].properties.contains("TAGS\u{1}old\u{2}"));
    assert_eq!(messages[0].born_timestamp, 1_700_000_000_000);
    assert_eq!(messages[0].store_timestamp, 1_700_000_001_000);

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn migrate_4x_imports_consumer_offsets() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-migrate-offsets-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log_path = dir.join("00000000000000000000");
    std::fs::write(
        &log_path,
        encode_record("offset-topic", b"offset-0", "", 0, 0),
    )
    .unwrap();
    let offset_path = dir.join("consumerOffset.json");
    std::fs::write(
        &offset_path,
        r#"{"offsetTable":{"offset-group@offset-topic@0":1}}"#,
    )
    .unwrap();

    let store_root = dir.join("store");
    let imported = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&log_path)
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("1")
        .arg("--consumer-offset-json")
        .arg(&offset_path)
        .output()
        .expect("run migrate-4x import with offsets");
    assert!(
        imported.status.success(),
        "import stderr: {}",
        String::from_utf8_lossy(&imported.stderr)
    );
    let stdout = String::from_utf8_lossy(&imported.stdout);
    assert!(
        stdout.contains("imported 1 consumer offsets"),
        "stdout: {stdout}"
    );

    let store = mq_broker::store::BrokerStore::open(&store_root, 1).expect("open store");
    assert_eq!(
        store.query_offset("offset-group", "offset-topic", 0),
        1,
        "consumer offset must be imported"
    );
    drop(store);

    let printed = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("1")
        .arg("--print-consumer-offsets")
        .output()
        .expect("run migrate-4x print offsets");
    assert!(printed.status.success());
    let stdout = String::from_utf8_lossy(&printed.stdout);
    assert!(
        stdout.contains("offset-group@offset-topic@0=1"),
        "stdout: {stdout}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn migrate_4x_preserves_original_queue_ids() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-migrate-queues-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let log_path = dir.join("00000000000000000000");
    let mut file = encode_record("queue-topic", b"queue-0", "", 0, 0);
    file.extend_from_slice(&encode_record("queue-topic", b"queue-1", "", 1, 1));
    std::fs::write(&log_path, &file).unwrap();

    let store_root = dir.join("store");
    let imported = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&log_path)
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("2")
        .output()
        .expect("run migrate-4x import");
    assert!(
        imported.status.success(),
        "import stderr: {}",
        String::from_utf8_lossy(&imported.stderr)
    );

    let store = mq_broker::store::BrokerStore::open(&store_root, 2).expect("open store");
    let (queue0, _, _) = store.read("queue-topic", 0, 0, 8).expect("read queue 0");
    let (queue1, _, _) = store.read("queue-topic", 1, 0, 8).expect("read queue 1");
    assert_eq!(queue0.len(), 1);
    assert_eq!(queue1.len(), 1);
    assert_eq!(&queue0[0].body[..], b"queue-0");
    assert_eq!(&queue1[0].body[..], b"queue-1");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn migrate_4x_scans_a_directory_and_exports_back_to_4x() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-migrate-dir-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let segment_dir = dir.join("commitlog");
    std::fs::create_dir_all(&segment_dir).unwrap();
    std::fs::write(
        segment_dir.join("00000000000000000000"),
        encode_record("dir-topic", b"dir-0", "", 0, 0),
    )
    .unwrap();
    std::fs::write(
        segment_dir.join("00000000000001000000"),
        encode_record("dir-topic", b"dir-1", "", 0, 1),
    )
    .unwrap();

    let dry = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&segment_dir)
        .arg("--dry-run")
        .output()
        .expect("run migrate-4x");
    assert!(
        dry.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert!(String::from_utf8_lossy(&dry.stdout).contains("parsed 2 records"));

    let store_root = dir.join("store");
    let imported = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--commitlog")
        .arg(&segment_dir)
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("1")
        .output()
        .expect("import directory");
    assert!(imported.status.success());

    // Export the same store as a 4.9.x CommitLog and parse it back.
    let exported = dir.join("exported-commitlog");
    let export = Command::new(env!("CARGO_BIN_EXE_migrate-4x"))
        .arg("--store-root")
        .arg(&store_root)
        .arg("--queue-nums")
        .arg("1")
        .arg("--export-4x")
        .arg(&exported)
        .output()
        .expect("export store");
    assert!(
        export.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&export.stderr)
    );
    assert!(String::from_utf8_lossy(&export.stdout).contains("exported 2 records"));

    let bytes = std::fs::read(&exported).unwrap();
    let records = mq_broker::commitlog4x::parse_commitlog(&bytes).expect("parse export");
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].topic, "dir-topic");
    assert_eq!(records[0].body, b"dir-0");
    assert_eq!(records[1].body, b"dir-1");
    assert_eq!(records[1].queue_offset, 1);
    let first_total =
        88 + records[0].body.len() + 1 + records[0].topic.len() + 2 + records[0].properties.len();
    assert_eq!(records[1].physical_offset, first_total as i64);

    let _ = std::fs::remove_dir_all(&dir);
}
