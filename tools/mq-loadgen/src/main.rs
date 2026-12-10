//! Low-overhead RocketMQ remoting load generator.
//!
//! Persistent TCP connections, several SEND_MESSAGE_V2 requests in flight per
//! connection, and no client-side delivery machinery, so the broker can be
//! measured without the Java async producer becoming the bottleneck.
//!
//! ```text
//! mq-loadgen --broker 127.0.0.1:10911 --topic Bench --count 200000 \
//!            --connections 8 --pipeline 64 --size 1024 --queues 4
//! ```

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use mq_protocol::request_code;
use mq_protocol::{decode_frame, RemotingCommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn opaque() -> i32 {
    static NEXT: AtomicI32 = AtomicI32::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn arg(args: &[String], key: &str, default: &str) -> String {
    args.iter()
        .position(|value| value == key)
        .and_then(|index| args.get(index + 1))
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

async fn read_response(stream: &mut TcpStream) -> std::io::Result<RemotingCommand> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = i32::from_be_bytes(len_buf);
    if !(0..=64 * 1024 * 1024).contains(&len) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid frame length {len}"),
        ));
    }
    let mut buf = BytesMut::with_capacity(4 + len as usize);
    buf.extend_from_slice(&len_buf);
    buf.resize(4 + len as usize, 0);
    stream.read_exact(&mut buf[4..]).await?;
    let frame = decode_frame(&mut buf)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "partial frame"))?;
    RemotingCommand::decode(frame)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))
}

fn send_request(topic: &str, body: &Bytes, queue_id: i32) -> RemotingCommand {
    let msg_id = mq_protocol::message::new_msg_id();
    let properties = format!("UNIQ_KEY\u{1}{msg_id}\u{2}");
    let mut command = RemotingCommand::request(request_code::SEND_MESSAGE_V2, opaque());
    command.put_ext("a", "loadgen-producer");
    command.put_ext("b", topic);
    command.put_ext("c", "4");
    command.put_ext("d", "4");
    command.put_ext("e", queue_id.to_string());
    command.put_ext("f", "0");
    command.put_ext("g", mq_common::now_ms().to_string());
    command.put_ext("h", "0");
    command.put_ext("i", &properties);
    command.put_ext("j", "0");
    command.body = body.clone();
    command
}

fn pull_request(
    topic: &str,
    group: &str,
    queue_id: i32,
    offset: i64,
    batch: i32,
) -> RemotingCommand {
    let mut command = RemotingCommand::request(request_code::PULL_MESSAGE, opaque());
    command.put_ext("consumerGroup", group);
    command.put_ext("topic", topic);
    command.put_ext("queueId", queue_id.to_string());
    command.put_ext("queueOffset", offset.to_string());
    command.put_ext("maxMsgNums", batch.to_string());
    command.put_ext("sysFlag", "0");
    command.put_ext("commitOffset", "-1");
    command.put_ext("suspendTimeoutMillis", "0");
    command.put_ext("subscription", "*");
    command.put_ext("subVersion", "0");
    command.put_ext("expressionType", "TAG");
    command
}

/// 4.9.8 pull body: consecutive messages, each starting with a big-endian
/// total size that covers the whole record.
fn count_pulled(body: &[u8]) -> (u64, u64) {
    let mut offset = 0usize;
    let mut count = 0u64;
    while offset + 4 <= body.len() {
        let total = u32::from_be_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
        if total < 8 || offset + total > body.len() {
            break;
        }
        count += 1;
        offset += total;
    }
    (count, body.len() as u64)
}

fn ext_i64(command: &RemotingCommand, key: &str) -> i64 {
    command
        .ext_fields
        .as_ref()
        .and_then(|fields| fields.get(key))
        .and_then(|value| value.parse().ok())
        .unwrap_or(-1)
}

async fn drive_pull(
    broker: &str,
    topic: &str,
    group: &str,
    queues: i32,
    batch: i32,
    requests: usize,
) -> (u64, u64, u64) {
    let messages = Arc::new(AtomicU64::new(0));
    let requests_done = Arc::new(AtomicU64::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for queue_id in 0..queues.max(1) {
        let broker = broker.to_string();
        let topic = topic.to_string();
        let group = group.to_string();
        let messages = Arc::clone(&messages);
        let requests_done = Arc::clone(&requests_done);
        let bytes = Arc::clone(&bytes);
        tasks.push(tokio::spawn(async move {
            let mut stream = match TcpStream::connect(&broker).await {
                Ok(stream) => stream,
                Err(_) => return,
            };
            let _ = stream.set_nodelay(true);
            let mut offset = 0i64;
            for _ in 0..requests {
                let command = pull_request(&topic, &group, queue_id, offset, batch);
                match command.encode() {
                    Ok(frame) => {
                        if stream.write_all(&frame).await.is_err() {
                            return;
                        }
                        let _ = stream.flush().await;
                    }
                    Err(_) => return,
                }
                match read_response(&mut stream).await {
                    Ok(response) if response.code == 0 => {
                        let (count, size) = count_pulled(&response.body);
                        messages.fetch_add(count, Ordering::Relaxed);
                        bytes.fetch_add(size, Ordering::Relaxed);
                        requests_done.fetch_add(1, Ordering::Relaxed);
                        let next = ext_i64(&response, "nextBeginOffset");
                        if next > offset {
                            offset = next;
                        }
                    }
                    _ => return,
                }
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    (
        messages.load(Ordering::Relaxed),
        requests_done.load(Ordering::Relaxed),
        bytes.load(Ordering::Relaxed),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let broker = arg(&args, "--broker", "127.0.0.1:10911");
    let topic = arg(&args, "--topic", "LoadGen");
    let count: usize = arg(&args, "--count", "200000").parse()?;
    let connections: usize = arg(&args, "--connections", "8").parse()?;
    let pipeline: usize = arg(&args, "--pipeline", "64").parse()?;
    let size: usize = arg(&args, "--size", "1024").parse()?;
    let queues: i32 = arg(&args, "--queues", "4").parse()?;
    let warmup: usize = arg(&args, "--warmup", "0").parse()?;

    let body = Bytes::from(vec![b'x'; size]);
    let mode = arg(&args, "--mode", "send");
    if mode == "cpu" {
        let ms: u64 = arg(&args, "--calib-ms", "300").parse()?;
        let started = Instant::now();
        let mut value = 0x9e37_79b9u64;
        let mut ops = 0u64;
        while started.elapsed().as_millis() < ms as u128 {
            value = value
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ops += 1;
        }
        println!(
            "LOADGEN mode=cpu ms={} ops={} ops_per_ms={} checksum={}",
            ms,
            ops,
            ops / ms.max(1),
            std::hint::black_box(value)
        );
        return Ok(());
    }
    if mode == "pull" {
        let group = arg(&args, "--group", "loadgen-consumer");
        let batch: i32 = arg(&args, "--pull-batch", "32").parse()?;
        let requests: usize = arg(&args, "--pull-requests", "2000").parse()?;
        let started = Instant::now();
        let (messages, requests_done, bytes) =
            drive_pull(&broker, &topic, &group, queues, batch, requests).await;
        let elapsed_ms = started.elapsed().as_millis().max(1);
        println!(
            "LOADGEN mode=pull connections={} batch={} requests={} messages={} ok_requests={} bytes={} elapsed_ms={} msg_tps={} req_tps={}",
            queues,
            batch,
            requests,
            messages,
            requests_done,
            bytes,
            elapsed_ms,
            messages * 1000 / elapsed_ms as u64,
            requests_done * 1000 / elapsed_ms as u64
        );
        return Ok(());
    }
    if warmup > 0 {
        // Warm the broker (and its file cache) before the timed phase so the
        // first run of a batch is not systematically slower than later ones.
        let _ = drive(
            &broker,
            &topic,
            warmup,
            connections.min(4),
            pipeline.min(16),
            &body,
            queues,
        )
        .await;
    }
    let started = Instant::now();
    let (ok, failed) = drive(&broker, &topic, count, connections, pipeline, &body, queues).await;
    let elapsed_ms = started.elapsed().as_millis().max(1);
    println!(
        "LOADGEN connections={} pipeline={} count={} size={} warmup={} ok={} failed={} elapsed_ms={} tps={}",
        connections,
        pipeline,
        count,
        size,
        warmup,
        ok,
        failed,
        elapsed_ms,
        ok * 1000 / elapsed_ms as u64
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn drive(
    broker: &str,
    topic: &str,
    count: usize,
    connections: usize,
    pipeline: usize,
    body: &Bytes,
    queues: i32,
) -> (u64, u64) {
    let ok = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let per_connection = count.div_ceil(connections.max(1));
    let mut tasks = Vec::with_capacity(connections);
    for connection in 0..connections {
        let broker = broker.to_string();
        let topic = topic.to_string();
        let body = body.clone();
        let ok = Arc::clone(&ok);
        let failed = Arc::clone(&failed);
        tasks.push(tokio::spawn(async move {
            let mut stream = match TcpStream::connect(&broker).await {
                Ok(stream) => stream,
                Err(_) => {
                    failed.fetch_add(per_connection as u64, Ordering::Relaxed);
                    return;
                }
            };
            let _ = stream.set_nodelay(true);
            let mut sent = 0usize;
            while sent < per_connection {
                let batch = pipeline.min(per_connection - sent);
                for index in 0..batch {
                    let queue_id = ((connection + sent + index) as i32) % queues.max(1);
                    let command = send_request(&topic, &body, queue_id);
                    match command.encode() {
                        Ok(frame) => {
                            if stream.write_all(&frame).await.is_err() {
                                failed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                let _ = stream.flush().await;
                for _ in 0..batch {
                    match read_response(&mut stream).await {
                        Ok(response) if response.code == 0 => {
                            ok.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                    }
                }
                sent += batch;
            }
        }));
    }
    for task in tasks {
        let _ = task.await;
    }
    (ok.load(Ordering::Relaxed), failed.load(Ordering::Relaxed))
}
