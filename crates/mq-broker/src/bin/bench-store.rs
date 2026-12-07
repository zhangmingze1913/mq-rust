//! Bulk-append / startup benchmark for the broker store (R675).
//!
//! ```text
//! bench-store --store-root <dir> --messages 1000000 --topic bench --batch 1000
//! bench-store --store-root <dir> --open-only
//! ```
//!
//! The first form appends messages in batches, optionally writes a checkpoint
//! snapshot (`--checkpoint`) and prints throughput. `--open-only` times a cold
//! open and reports whether the snapshot or the commitlog replay was used.

use bytes::Bytes;
use mq_broker::store::BrokerStore;
use mq_protocol::message::{new_msg_id, StoredMessage};
use std::time::Instant;

fn message(topic: &str, seq: u64, body_len: usize) -> StoredMessage {
    let body = format!("{seq:0>width$}", width = body_len.min(200));
    StoredMessage {
        msg_id: new_msg_id(),
        topic: topic.to_string(),
        queue_id: (seq % 4) as i32,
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
        body: Bytes::from(body.into_bytes()),
        properties: String::new(),
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mut store_root = None;
    let mut messages: u64 = 100_000;
    let mut topic = "bench".to_string();
    let mut batch: usize = 1000;
    let mut body_len: usize = 64;
    let mut checkpoint = false;
    let mut open_only = false;
    let mut lazy_open = false;
    let mut lookup_id = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--store-root" => store_root = args.next(),
            "--messages" => messages = args.next().and_then(|v| v.parse().ok()).unwrap_or(100_000),
            "--topic" => topic = args.next().unwrap_or_else(|| "bench".to_string()),
            "--batch" => batch = args.next().and_then(|v| v.parse().ok()).unwrap_or(1000),
            "--body-len" => body_len = args.next().and_then(|v| v.parse().ok()).unwrap_or(64),
            "--checkpoint" => checkpoint = true,
            "--open-only" => open_only = true,
            "--lazy-open" => lazy_open = true,
            "--lookup-id" => lookup_id = true,
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    let Some(store_root) = store_root else {
        eprintln!("--store-root is required");
        std::process::exit(2);
    };
    let batch = batch.max(1);

    if open_only {
        let started = Instant::now();
        let opened = if lazy_open {
            BrokerStore::open_lazy(&store_root, 4, 4)
        } else {
            BrokerStore::open(&store_root, 4)
        };
        let store = match opened {
            Ok(store) => store,
            Err(err) => {
                eprintln!("open failed: {err}");
                std::process::exit(1);
            }
        };
        let open_ms = started.elapsed().as_millis();
        if lookup_id {
            let lookup_started = Instant::now();
            let _ = store.message_by_id("bench-missing-id");
            println!("lookup_id ms={}", lookup_started.elapsed().as_millis());
        }
        let (count, bytes) = store
            .topic_stats()
            .into_iter()
            .fold((0usize, 0u64), |acc, stats| {
                (acc.0 + stats.1, acc.1 + stats.2)
            });
        println!(
            "open_only ms={open_ms} snapshot={} messages={count} bytes={bytes}",
            store.restored_from_snapshot()
        );
        return;
    }

    let store = match BrokerStore::open(&store_root, 4) {
        Ok(store) => store,
        Err(err) => {
            eprintln!("open failed: {err}");
            std::process::exit(1);
        }
    };
    let started = Instant::now();
    let mut appended = 0u64;
    while appended < messages {
        let count = (messages - appended).min(batch as u64);
        let msgs: Vec<StoredMessage> = (0..count)
            .map(|offset| message(&topic, appended + offset, body_len))
            .collect();
        match store.append_batch(msgs) {
            Ok(saved) => appended += saved.len() as u64,
            Err(err) => {
                eprintln!("append failed: {err}");
                std::process::exit(1);
            }
        }
    }
    let elapsed = started.elapsed();
    let per_sec = messages as f64 / elapsed.as_secs_f64();
    println!(
        "append messages={messages} ms={} rate={per_sec:.0}/s",
        elapsed.as_millis()
    );

    if checkpoint {
        let started = Instant::now();
        match store.checkpoint() {
            Ok(()) => println!("checkpoint ms={}", started.elapsed().as_millis()),
            Err(err) => eprintln!("checkpoint failed: {err}"),
        }
    }
}
