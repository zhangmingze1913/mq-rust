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
