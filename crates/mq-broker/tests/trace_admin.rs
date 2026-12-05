//! Admin trace pagination over time/topic.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use mq_broker::admin;
use mq_broker::audit::AuditLog;
use mq_broker::store::BrokerStore;
use mq_broker::trace::TraceLog;

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn request(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn traces_support_time_and_offset_paging() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-traces-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let audit = Arc::new(AuditLog::open(dir.join("audit.jsonl")).unwrap());
    let trace = Arc::new(TraceLog::new(100));
    for i in 0..3 {
        trace.record(
            "send",
            "trace-topic",
            0,
            i,
            &format!("msg-{i}"),
            Some("group"),
        );
    }
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let store_root = dir.to_string_lossy().to_string();
    tokio::spawn(admin::serve(
        store,
        audit,
        None,
        addr,
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1:10911".to_string(),
        None,
        None,
        trace,
        Arc::new(OnceLock::new()),
        store_root,
    ));

    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let page = request(port, "/traces?topic=trace-topic&limit=1&offset=1");
    assert!(page.contains("\"event\":\"send\""));
    assert!(page.contains("msg-1") || page.contains("msg-2"));
    let now = mq_common::now_ms();
    let filtered = request(
        port,
        &format!(
            "/traces?topic=trace-topic&from={}&to={}",
            now - 60_000,
            now + 60_000
        ),
    );
    assert!(filtered.contains("msg-0"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trace_contexts_use_the_4x_shape() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-traces-4x-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let audit = Arc::new(AuditLog::open(dir.join("audit.jsonl")).unwrap());
    let trace = Arc::new(TraceLog::new(100));
    trace.record("send", "trace-4x-topic", 0, 0, "msg-4x", Some("group-4x"));
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    tokio::spawn(admin::serve(
        store,
        audit,
        None,
        addr,
        Arc::new(AtomicBool::new(false)),
        "127.0.0.1:10911".to_string(),
        None,
        None,
        trace,
        Arc::new(OnceLock::new()),
        dir.to_string_lossy().to_string(),
    ));
    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let response = request(port, "/traces/4x?limit=10");
    assert!(response.contains("200 OK"), "response: {response}");
    let body = response.split("\r\n\r\n").nth(1).unwrap_or_default();
    let contexts: serde_json::Value = serde_json::from_str(body).expect("json body");
    let first = &contexts[0];
    assert_eq!(first.get("traceType").and_then(|v| v.as_str()), Some("Pub"));
    assert_eq!(
        first.get("groupName").and_then(|v| v.as_str()),
        Some("group-4x")
    );
    assert_eq!(
        first.get("requestId").and_then(|v| v.as_str()),
        Some("msg-4x")
    );
    let bean = &first.get("traceBeans").and_then(|v| v.as_array()).unwrap()[0];
    assert_eq!(
        bean.get("topic").and_then(|v| v.as_str()),
        Some("trace-4x-topic")
    );
    assert_eq!(bean.get("msgId").and_then(|v| v.as_str()), Some("msg-4x"));
    assert_eq!(bean.get("msgType").and_then(|v| v.as_str()), Some("Normal"));

    let _ = std::fs::remove_dir_all(&dir);
}
