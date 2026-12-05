//! Import an Apache RocketMQ 4.9.x CommitLog file into an mq-rust store.
//!
//! ```text
//! migrate-4x --commitlog /path/00000000000000000000 --store-root ./data/store
//! migrate-4x --commitlog /path/00000000000000000000 --dry-run
//! ```
//!
//! The tool preserves topic, body, properties, timestamps, flags and host
//! information. Queue offsets and physical offsets are reassigned by the
//! mq-rust writer (the destination store keeps its own layout), so consumers
//! start from offset 0 of the imported data.

use bytes::Bytes;
use mq_broker::commitlog4x::parse_commitlog;
use mq_broker::store::BrokerStore;
use mq_protocol::message::{new_msg_id, StoredMessage};

fn main() {
    let mut args = std::env::args().skip(1);
    let mut commitlog: Option<String> = None;
    let mut store_root: Option<String> = None;
    let mut queue_nums: i32 = 4;
    let mut dry_run = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--commitlog" => commitlog = args.next(),
            "--store-root" => store_root = args.next(),
            "--queue-nums" => {
                queue_nums = args
                    .next()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(4);
            }
            "--dry-run" => dry_run = true,
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    let Some(commitlog) = commitlog else {
        eprintln!("usage: migrate-4x --commitlog <file> [--store-root <dir>] [--queue-nums N] [--dry-run]");
        std::process::exit(2);
    };
    let bytes = match std::fs::read(&commitlog) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!("cannot read {commitlog}: {err}");
            std::process::exit(1);
        }
    };
    let records = match parse_commitlog(&bytes) {
        Ok(records) => records,
        Err(err) => {
            eprintln!("invalid 4.9.x commitlog: {err}");
            std::process::exit(1);
        }
    };
    let total_body: usize = records.iter().map(|record| record.body.len()).sum();
    println!(
        "parsed {} records ({} body bytes) from {}",
        records.len(),
        total_body,
        commitlog
    );
    let mut topics: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for record in &records {
        *topics.entry(record.topic.clone()).or_default() += 1;
    }
    for (topic, count) in &topics {
        println!("  {topic}: {count}");
    }
    if dry_run {
        println!("dry run: nothing written");
        return;
    }
    let Some(store_root) = store_root else {
        eprintln!("--store-root is required unless --dry-run is used");
        std::process::exit(2);
    };
    let store = match BrokerStore::open(&store_root, queue_nums) {
        Ok(store) => store,
        Err(err) => {
            eprintln!("cannot open store {store_root}: {err}");
            std::process::exit(1);
        }
    };
    let mut imported = 0usize;
    for record in records {
        let queue_id = if queue_nums > 0 {
            record.queue_id.rem_euclid(queue_nums)
        } else {
            0
        };
        let message = StoredMessage {
            msg_id: new_msg_id(),
            topic: record.topic,
            queue_id,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: record.sys_flag,
            flag: record.flag,
            born_timestamp: record.born_timestamp,
            born_host: record.born_ip,
            born_port: record.born_port as u16,
            store_timestamp: record.store_timestamp,
            store_host: record.store_ip,
            store_port: record.store_port as u16,
            reconsume_times: record.reconsume_times,
            prepared_transaction_offset: record.prepared_transaction_offset,
            body: Bytes::from(record.body),
            properties: record.properties,
        };
        if let Err(err) = store.append(message) {
            eprintln!("append failed after {imported} records: {err}");
            std::process::exit(1);
        }
        imported += 1;
    }
    println!("imported {imported} records into {store_root} (queue-nums {queue_nums})");
}
