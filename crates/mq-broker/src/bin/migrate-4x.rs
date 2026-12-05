//! Import an Apache RocketMQ 4.9.x CommitLog file into an mq-rust store.
//!
//! ```text
//! migrate-4x --commitlog /path/00000000000000000000 --store-root ./data/store
//! migrate-4x --commitlog /path/00000000000000000000 --dry-run
//! migrate-4x --commitlog /path/commitlog --store-root ./data/store  # directory
//! migrate-4x --store-root ./data/store --export-4x /tmp/00000000000000000000
//! ```
//!
//! The tool preserves topic, body, properties, timestamps, flags and host
//! information. Queue offsets and physical offsets are reassigned by the
//! mq-rust writer (the destination store keeps its own layout), so consumers
//! start from offset 0 of the imported data.

use bytes::Bytes;
use mq_broker::commitlog4x::{encode_commitlog, parse_commitlog, CommitLogRecord};
use mq_broker::store::BrokerStore;
use mq_protocol::message::{new_msg_id, StoredMessage};

fn main() {
    let mut args = std::env::args().skip(1);
    let mut commitlog: Option<String> = None;
    let mut store_root: Option<String> = None;
    let mut queue_nums: i32 = 4;
    let mut shards: usize = 1;
    let mut dry_run = false;
    let mut export_4x: Option<String> = None;
    let mut consumer_offset_json: Option<String> = None;
    let mut print_consumer_offsets = false;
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
            "--shards" => {
                shards = args
                    .next()
                    .and_then(|value| value.parse().ok())
                    .filter(|value| *value > 0)
                    .unwrap_or(1);
            }
            "--dry-run" => dry_run = true,
            "--export-4x" => export_4x = args.next(),
            "--consumer-offset-json" => consumer_offset_json = args.next(),
            "--print-consumer-offsets" => print_consumer_offsets = true,
            other => {
                eprintln!("unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    // Inspection helper: print the consumer offsets stored in an mq-rust store
    // so migration scripts can assert what was imported.
    if print_consumer_offsets {
        let Some(store_root) = store_root.clone() else {
            eprintln!("--store-root is required with --print-consumer-offsets");
            std::process::exit(2);
        };
        let store = match BrokerStore::open_sharded(&store_root, queue_nums, shards) {
            Ok(store) => store,
            Err(err) => {
                eprintln!("cannot open store {store_root}: {err}");
                std::process::exit(1);
            }
        };
        let mut printed = 0usize;
        for (group, topic, queue_id, offset) in store.all_consumer_offsets() {
            println!("{group}@{topic}@{queue_id}={offset}");
            printed += 1;
        }
        println!("offsets {printed}");
        return;
    }

    // Reverse direction: dump an mq-rust store as a 4.9.x CommitLog file.
    if let Some(export) = export_4x {
        let Some(store_root) = store_root.clone() else {
            eprintln!("--store-root is required with --export-4x");
            std::process::exit(2);
        };
        let store = match BrokerStore::open_sharded(&store_root, queue_nums, shards) {
            Ok(store) => store,
            Err(err) => {
                eprintln!("cannot open store {store_root}: {err}");
                std::process::exit(1);
            }
        };
        let mut records = Vec::new();
        for topic in store.topic_names() {
            for queue_id in 0..store.queue_nums() {
                let min = store.min_offset(&topic, queue_id);
                let max = store.max_offset(&topic, queue_id);
                if max <= min {
                    continue;
                }
                let Ok((messages, _, _)) = store.read(&topic, queue_id, min, (max - min) as usize)
                else {
                    continue;
                };
                for message in messages {
                    records.push(CommitLogRecord {
                        physical_offset: 0,
                        queue_id,
                        flag: message.flag,
                        queue_offset: message.queue_offset,
                        sys_flag: message.sys_flag,
                        born_timestamp: message.born_timestamp,
                        born_ip: message.born_host,
                        born_port: i32::from(message.born_port),
                        store_timestamp: message.store_timestamp,
                        store_ip: message.store_host,
                        store_port: i32::from(message.store_port),
                        reconsume_times: message.reconsume_times,
                        prepared_transaction_offset: message.prepared_transaction_offset,
                        body: message.body.to_vec(),
                        topic: message.topic,
                        properties: message.properties,
                        crc_valid: true,
                    });
                }
            }
        }
        if let Err(err) = std::fs::write(&export, encode_commitlog(&records)) {
            eprintln!("cannot write {export}: {err}");
            std::process::exit(1);
        }
        println!("exported {} records to {export}", records.len());
        return;
    }
    let Some(commitlog) = commitlog else {
        eprintln!("usage: migrate-4x --commitlog <file|dir> [--store-root <dir>] [--queue-nums N] [--dry-run]");
        eprintln!("       migrate-4x --store-root <dir> --export-4x <file>");
        eprintln!(
            "       migrate-4x --commitlog <file|dir> --store-root <dir> [--consumer-offset-json <file>]"
        );
        eprintln!("       migrate-4x --store-root <dir> --print-consumer-offsets");
        std::process::exit(2);
    };
    // A 4.9.8 data directory keeps one CommitLog file per segment; read them in
    // name order so the imported sequence matches the original write order.
    let mut paths = Vec::new();
    let meta = match std::fs::metadata(&commitlog) {
        Ok(meta) => meta,
        Err(err) => {
            eprintln!("cannot stat {commitlog}: {err}");
            std::process::exit(1);
        }
    };
    if meta.is_dir() {
        let entries = match std::fs::read_dir(&commitlog) {
            Ok(entries) => entries,
            Err(err) => {
                eprintln!("cannot read directory {commitlog}: {err}");
                std::process::exit(1);
            }
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() {
                paths.push(path);
            }
        }
        paths.sort();
    } else {
        paths.push(std::path::PathBuf::from(&commitlog));
    }
    let mut records = Vec::new();
    for path in &paths {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(err) => {
                eprintln!("cannot read {}: {err}", path.display());
                std::process::exit(1);
            }
        };
        match parse_commitlog(&bytes) {
            Ok(mut parsed) => records.append(&mut parsed),
            Err(err) => {
                eprintln!("invalid 4.9.x commitlog {}: {err}", path.display());
                std::process::exit(1);
            }
        }
    }
    let total_body: usize = records.iter().map(|record| record.body.len()).sum();
    let bad_crc = records.iter().filter(|record| !record.crc_valid).count();
    if bad_crc > 0 {
        eprintln!("warning: {bad_crc} record(s) have a body CRC mismatch; importing anyway");
    }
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
    let store = match BrokerStore::open_sharded(&store_root, queue_nums, shards) {
        Ok(store) => store,
        Err(err) => {
            eprintln!("cannot open store {store_root}: {err}");
            std::process::exit(1);
        }
    };
    let mut imported = 0usize;
    for record in records {
        // Keep the original queue when the target has enough queues, so the
        // imported ConsumeQueue layout matches the 4.9.x source; otherwise fold
        // the id into the available range.
        let queue_id = if queue_nums > 0 && record.queue_id >= 0 && record.queue_id < queue_nums {
            record.queue_id
        } else if queue_nums > 0 {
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
    if let Some(path) = consumer_offset_json {
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(err) => {
                eprintln!("cannot read consumer offsets {path}: {err}");
                std::process::exit(1);
            }
        };
        let value: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(err) => {
                eprintln!("cannot parse consumer offsets {path}: {err}");
                std::process::exit(1);
            }
        };
        // 4.9.x config/consumerOffset.json wraps the map in "offsetTable";
        // accept a bare map as well.
        let table = value.get("offsetTable").cloned().unwrap_or(value);
        let mut offsets = 0usize;
        if let Some(map) = table.as_object() {
            for (key, offset) in map {
                let Some(offset) = offset.as_i64() else {
                    continue;
                };
                // key = group@topic@queueId
                let parts: Vec<&str> = key.rsplitn(3, '@').collect();
                if parts.len() != 3 {
                    continue;
                }
                let Ok(queue_id) = parts[0].parse::<i32>() else {
                    continue;
                };
                if queue_id < 0 || (queue_nums > 0 && queue_id >= queue_nums) {
                    continue;
                }
                store.update_offset(parts[2], parts[1], queue_id, offset);
                offsets += 1;
            }
        }
        println!("imported {offsets} consumer offsets from {path}");
    }
    println!("imported {imported} records into {store_root} (queue-nums {queue_nums})");
}
