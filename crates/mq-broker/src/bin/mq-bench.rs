//! Local store microbenchmark and a Remoting end-to-end mode.
//!
//! Without `--addr` this measures `BrokerStore` append/read in one process.
//! With `--addr` it drives a running broker over the Remoting protocol:
//! `--messages` synchronous sends followed by pulls that drain the queue.
//! It is not a replacement for the Kiri full-link matrix.

use clap::Parser;
use mq_protocol::message::StoredMessage;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::TcpStream;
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
    /// Broker Remoting address; when set, run the network benchmark instead of
    /// the in-process store one.
    #[arg(long)]
    addr: Option<String>,
    /// Pull batch size for the network benchmark.
    #[arg(long, default_value_t = 32)]
    batch: i32,
    /// Concurrent sender connections for the network benchmark.
    #[arg(long, default_value_t = 1)]
    concurrency: usize,
}

fn percentile(sorted: &[u128], pct: f64) -> u128 {
    if sorted.is_empty() {
        return 0;
    }
    let index = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[index.min(sorted.len() - 1)]
}

fn call(stream: &mut TcpStream, command: RemotingCommand) -> RemotingCommand {
    stream.write_all(&command.encode().unwrap()).unwrap();
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 64 * 1024];
    loop {
        let read = stream.read(&mut chunk).expect("read response");
        assert!(read > 0, "broker closed the connection");
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(frame) = decode_frame(&mut buffer).unwrap() {
            return RemotingCommand::decode(frame).unwrap();
        }
    }
}

fn send_batch(
    addr: &str,
    topic: &str,
    payload: usize,
    count: usize,
) -> Result<(Vec<u128>, std::time::Duration), Box<dyn std::error::Error + Send + Sync>> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;
    let body = vec![b'x'; payload.max(1)];
    let mut latencies = Vec::with_capacity(count);
    let start = Instant::now();
    for index in 0..count {
        let mut command = RemotingCommand::request(request_code::SEND_MESSAGE, index as i32);
        command.put_ext("producerGroup", "bench-producer");
        command.put_ext("topic", topic);
        command.put_ext("queueId", "0");
        command.put_ext("sysFlag", "0");
        command.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        command.put_ext("flag", "0");
        command.body = bytes::Bytes::from(body.clone());
        let op = Instant::now();
        let response = call(&mut stream, command);
        latencies.push(op.elapsed().as_nanos());
        assert_eq!(response.code, 0, "send failed: {:?}", response.remark);
    }
    Ok((latencies, start.elapsed()))
}

fn network_bench(args: &Args, addr: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let concurrency = args.concurrency.max(1);
    let per_thread = args.messages / concurrency;
    let mut handles = Vec::with_capacity(concurrency);
    let overall_start = Instant::now();
    for thread in 0..concurrency {
        let count = if thread == 0 {
            per_thread + args.messages % concurrency
        } else {
            per_thread
        };
        let addr = addr.to_string();
        let topic = args.topic.clone();
        let payload = args.payload;
        handles.push(std::thread::spawn(move || {
            send_batch(&addr, &topic, payload, count)
        }));
    }
    let mut send_latencies = Vec::with_capacity(args.messages);
    for handle in handles {
        let (latencies, _) = handle.join().expect("sender thread panicked")?;
        send_latencies.extend(latencies);
    }
    let send_elapsed = overall_start.elapsed();
    let mut stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;

    let mut pull_latencies = Vec::new();
    let mut pulled = 0usize;
    let pull_start = Instant::now();
    let mut offset = 0i64;
    while pulled < args.messages {
        let mut command = RemotingCommand::request(request_code::PULL_MESSAGE, 1);
        command.put_ext("consumerGroup", "bench-consumer");
        command.put_ext("topic", &args.topic);
        command.put_ext("queueId", "0");
        command.put_ext("queueOffset", offset.to_string());
        command.put_ext("maxMsgNums", args.batch.to_string());
        command.put_ext("sysFlag", "0");
        command.put_ext("commitOffset", "0");
        command.put_ext("suspendTimeoutMillis", "0");
        command.put_ext("subscription", "*");
        command.put_ext("subVersion", "0");
        command.put_ext("expressionType", "TAG");
        let op = Instant::now();
        let response = call(&mut stream, command);
        pull_latencies.push(op.elapsed().as_nanos());
        if response.code == mq_protocol::response_code::PULL_NOT_FOUND {
            // The consume queue is dispatched asynchronously; wait for it.
            std::thread::sleep(std::time::Duration::from_millis(2));
            continue;
        }
        if response.code == mq_protocol::response_code::PULL_RETRY_IMMEDIATELY {
            continue;
        }
        assert_eq!(response.code, 0, "pull failed: {:?}", response.remark);
        let count = count_messages(&response.body);
        pulled += count;
        offset = response
            .ext("nextBeginOffset")
            .and_then(|value| value.parse().ok())
            .unwrap_or(offset);
    }
    let pull_elapsed = pull_start.elapsed();

    send_latencies.sort_unstable();
    pull_latencies.sort_unstable();
    println!(
        "NET messages={} payload={} concurrency={} sent={} pulled={} send_elapsed_ms={} send_ops_per_sec={:.0} send_p50_us={:.1} send_p99_us={:.1} pull_elapsed_ms={} pull_ops_per_sec={:.0} pull_p50_us={:.1} pull_p99_us={:.1}",
        args.messages,
        args.payload,
        concurrency,
        args.messages,
        pulled,
        send_elapsed.as_millis(),
        args.messages as f64 / send_elapsed.as_secs_f64(),
        percentile(&send_latencies, 0.50) as f64 / 1_000.0,
        percentile(&send_latencies, 0.99) as f64 / 1_000.0,
        pull_elapsed.as_millis(),
        pulled as f64 / pull_elapsed.as_secs_f64(),
        percentile(&pull_latencies, 0.50) as f64 / 1_000.0,
        percentile(&pull_latencies, 0.99) as f64 / 1_000.0,
    );
    Ok(())
}

fn count_messages(body: &bytes::Bytes) -> usize {
    let mut count = 0;
    let mut rest = body.as_ref();
    while rest.len() >= 4 {
        // StoredMessage::encode prefixes a total size that includes the field.
        let size = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        if size < 4 || size > rest.len() {
            break;
        }
        rest = &rest[size..];
        count += 1;
    }
    count
}

fn store_bench(args: &Args) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args = Args::parse();
    match &args.addr {
        Some(addr) => network_bench(&args, addr),
        None => store_bench(&args),
    }
}
