//! Admin controller status/fence endpoints.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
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

fn request(port: u16, method: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn controller_fence_and_status() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-controller-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let audit = Arc::new(AuditLog::open(dir.join("audit.jsonl")).unwrap());
    let read_only = Arc::new(AtomicBool::new(false));
    let raft = Arc::new(OnceLock::new());
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let store_root = dir.to_string_lossy().to_string();
    tokio::spawn(admin::serve(
        store,
        audit,
        None,
        addr,
        Arc::clone(&read_only),
        "127.0.0.1:10911".to_string(),
        None,
        None,
        Arc::new(TraceLog::disabled()),
        raft,
        store_root,
    ));

    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let status = request(port, "GET", "/controller/status");
    assert!(status.contains("\"epoch\":0"));
    assert!(status.contains("\"fenced\":false"));
    assert!(status.contains("\"controller_epoch\":0"));
    let missing = request(port, "GET", "/controller/view");
    assert!(missing.contains("404"));
    std::fs::write(
        dir.join("controller-view.json"),
        "{\"master\":\"mq-broker-1:10921\",\"epoch\":2}",
    )
    .unwrap();
    let view = request(port, "GET", "/controller/view");
    assert!(view.contains("\"master\":\"mq-broker-1:10921\""));
    assert!(view.contains("\"epoch\":2"));
    let raft = request(port, "GET", "/raft/state");
    assert!(raft.contains("\"initialized\":false"));
    let remove = request(port, "POST", "/raft/remove?node=4");
    assert!(remove.contains("400"));

    let registered = request(port, "POST", "/controller/register?addr=b:10911");
    assert!(registered.contains("b:10911"));
    assert!(registered.contains("\"quorum\":1"));
    let master = request(port, "POST", "/controller/master?addr=b:10911");
    assert!(master.contains("\"epoch\":1"));
    assert!(master.contains("\"master\":\"b:10911\""));
    let heartbeat = request(port, "POST", "/controller/heartbeat?addr=b:10911");
    assert!(heartbeat.contains("b:10911"));
    assert!(heartbeat.contains("\"alive\":[\"b:10911\"]"));
    let elected = request(port, "POST", "/controller/elect");
    assert!(elected.contains("\"master\":\"b:10911\""));
    let sync = request(port, "GET", "/controller/sync-state-set");
    assert!(sync.contains("\"quorum\":1"));
    assert!(sync.contains("\"b:10911\""));
    let status = request(port, "GET", "/controller/status");
    assert!(status.contains("\"controller_epoch\":1"));
    assert!(status.contains("\"master\":\"b:10911\""));

    let fenced = request(port, "POST", "/controller/fence");
    assert!(fenced.contains("\"epoch\":1"));
    assert!(fenced.contains("\"fenced\":true"));
    assert!(read_only.load(Ordering::Relaxed));
    // Readiness must drop a fenced broker out of the Service endpoints.
    let ready_fenced = request(port, "GET", "/ready");
    assert!(ready_fenced.contains("503"));
    assert!(ready_fenced.contains("\"ready\":false"));
    // Liveness stays up: the process is healthy, it just must not serve.
    assert!(request(port, "GET", "/health").contains("200 OK"));

    let status = request(port, "GET", "/controller/status");
    assert!(status.contains("\"epoch\":1"));
    assert!(status.contains("\"fenced\":true"));

    let unfenced = request(port, "POST", "/controller/unfence");
    assert!(unfenced.contains("\"fenced\":false"));
    assert!(!read_only.load(Ordering::Relaxed));
    let ready = request(port, "GET", "/ready");
    assert!(ready.contains("200 OK"));
    assert!(ready.contains("\"ready\":true"));

    let _ = std::fs::remove_dir_all(&dir);
}

fn post_json(port: u16, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_and_checkpoint_endpoints() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-abort-admin-{}-{}",
        std::process::id(),
        mq_common::now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(BrokerStore::open(&dir, 1).unwrap());
    let audit = Arc::new(AuditLog::open(dir.join("audit.jsonl")).unwrap());
    let read_only = Arc::new(AtomicBool::new(false));
    let raft = Arc::new(OnceLock::new());
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    tokio::spawn(admin::serve(
        Arc::clone(&store),
        audit,
        None,
        addr,
        Arc::clone(&read_only),
        "127.0.0.1:10911".to_string(),
        None,
        None,
        Arc::new(TraceLog::disabled()),
        raft,
        dir.to_string_lossy().to_string(),
    ));
    for _ in 0..50 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let status = request(port, "GET", "/abort");
    assert!(status.contains("\"aborted\":false"), "status: {status}");

    let aborted = post_json(port, "/abort", "{\"reason\":\"disk failure\"}");
    assert!(aborted.contains("\"aborted\":true"), "aborted: {aborted}");
    assert!(aborted.contains("disk failure"));
    assert!(store.aborted());

    let cleared = request(port, "POST", "/abort/clear");
    assert!(cleared.contains("\"aborted\":false"), "cleared: {cleared}");
    assert!(!store.aborted());

    let checkpoint = request(port, "POST", "/checkpoint");
    assert!(
        checkpoint.contains("\"checkpointed\":true"),
        "checkpoint: {checkpoint}"
    );
    assert!(dir.join("checkpoint.json").exists());

    let _ = std::fs::remove_dir_all(&dir);
}
