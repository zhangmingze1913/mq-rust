use super::*;

#[test]
fn lazy_seeds_preallocated_rocketmq_consumequeue() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cq-lazy-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let queue_dir = dir.join("consumequeue").join("RealTopic").join("0");
    std::fs::create_dir_all(&queue_dir).unwrap();
    let mut data = vec![0u8; 6_000_000];
    for index in 0..2usize {
        let base = index * 20;
        data[base..base + 8].copy_from_slice(&((index as i64 + 1) * 392).to_be_bytes());
        data[base + 8..base + 12].copy_from_slice(&196i32.to_be_bytes());
    }
    std::fs::write(queue_dir.join("00000000000000000000"), &data).unwrap();

    let store = BrokerStore::open_lazy_with_options(
        &dir,
        1,
        1,
        false,
        256 * 1024 * 1024,
        false,
        false,
        false,
        mq_store::RecordFormat::RocketMq,
    )
    .expect("lazy open");
    assert_eq!(store.topic_names(), vec!["RealTopic".to_string()]);
    assert_eq!(store.max_offset("RealTopic", 0), 2);
    let _ = std::fs::remove_dir_all(&dir);
}
