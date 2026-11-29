//! Local store microbenchmark. This measures BrokerStore append/read in one
//! process; it is not a replacement for the Kiri full-link matrix.

use clap::Parser;
use mq_protocol::message::StoredMessage;
use std::sync::Arc;
use std::time::Instant;

#[derive(Parser, Debug)]
#[command(name = "mq-bench")]
struct Args {
    #[arg(long, default_value_t = 100_000)]
    messages: usize,
    #[arg(long, default_value_t = 128)]
    payload: usize,
    #[arg(long, default_value = "mq-bench")]
    topic: String,
}

fn percentile(sorted: &[u128], pct: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let store = Arc::new(mq_broker::store::BrokerStore::new(1));
    let body = vec![b'x'; args.payload.max(1)];
    let now = mq_common::now_ms();
    let mut latencies = Vec::with_capacity(args.messages);
    let start = Instant::now();
    for index in 0..args.messages {
        let message = StoredMessage {
            msg_id: format!("BENCH-{index:012}"),
            topic: args.topic.clone(),
            queue_id: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: now,
            born_host: [0; 4],
            born_port: 0,
            store_timestamp: now,
            store_host: [0; 4],
            store_port: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: bytes::Bytes::from(body.clone()),
            properties: "BENCH\u{1}1\u{2}".to_string(),
        };
        let op = Instant::now();
        store.append(message)?;
        latencies.push(op.elapsed().as_nanos());
    }
    let elapsed = start.elapsed();
    latencies.sort_unstable();
    let (messages, _, _) = store.read(&args.topic, 0, 0, args.messages)?;
    println!(
        "BENCH messages={} sent={} read={} bytes={} elapsed_ms={} ops_per_sec={:.0} p50_us={:.1} p99_us={:.1}",
        args.messages,
        args.messages,
        messages.len(),
        args.messages * args.payload,
        elapsed.as_millis(),
        args.messages as f64 / elapsed.as_secs_f64(),
        percentile(&latencies, 0.50) as f64 / 1_000.0,
        percentile(&latencies, 0.99) as f64 / 1_000.0,
    );
    Ok(())
}
