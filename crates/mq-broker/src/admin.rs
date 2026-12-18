//! Admin HTTP endpoints: health/readiness, stats, Raft state, transactions,
//! checkpoints, index queries, traces and controller/fence actions.
//! 管理 HTTP 端点：健康/就绪、统计、Raft 状态、事务、checkpoint、索引查询、
//! 轨迹以及 controller/fence 操作。
//!
//! The endpoints are side-effect-light by default; mutating handlers (checkpoint,
//! abort, fence, transaction intervention) are intended for operators and are
//! documented in the operations handbook.
//! 端点默认只读；会改变状态的 handler（checkpoint、abort、fence、事务干预）面向
//! 运维人员，语义见运维手册。
//!
//! `GET  /tx`                    -> JSON array of pending half transactions
//! `POST /tx/{id}/commit`        -> manually commit a half transaction
//! `POST /tx/{id}/rollback`      -> manually roll back a half transaction
//! `GET  /health`                -> OK

use crate::audit::AuditLog;
use crate::inbox::Inbox;
use crate::store::BrokerStore;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[allow(clippy::too_many_arguments)]
pub async fn serve(
    store: Arc<BrokerStore>,
    audit: Arc<AuditLog>,
    inbox: Option<Arc<Inbox>>,
    addr: SocketAddr,
    read_only: Arc<std::sync::atomic::AtomicBool>,
    advertise: String,
    fence_token: Option<String>,
    admin_token: Option<String>,
    trace: Arc<crate::trace::TraceLog>,
    raft: Arc<std::sync::OnceLock<Arc<mq_raft::MessageRaft>>>,
    store_root: String,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "admin endpoint listening");
    let advertise = Arc::new(advertise);
    let fence_token = Arc::new(fence_token);
    let admin_token = Arc::new(admin_token);
    let store_root = Arc::new(store_root);
    loop {
        let (stream, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        let audit = Arc::clone(&audit);
        let inbox = inbox.clone();
        let read_only = Arc::clone(&read_only);
        let advertise = Arc::clone(&advertise);
        let fence_token = Arc::clone(&fence_token);
        let admin_token = Arc::clone(&admin_token);
        let trace = Arc::clone(&trace);
        let raft = Arc::clone(&raft);
        let store_root = Arc::clone(&store_root);
        tokio::spawn(async move {
            let _ = handle(
                stream,
                store,
                audit,
                inbox,
                read_only,
                advertise,
                fence_token,
                admin_token,
                trace,
                raft,
                store_root,
            )
            .await;
        });
    }
}

#[allow(clippy::too_many_arguments)]
/// `/ready` body: fenced brokers and Raft followers are not ready.
fn readiness(fenced: bool, leader: Option<bool>) -> (&'static str, String) {
    if fenced {
        return (
            "503 Service Unavailable",
            serde_json::json!({"ready": false, "reason": "fenced"}).to_string(),
        );
    }
    match leader {
        Some(false) => (
            "503 Service Unavailable",
            serde_json::json!({"ready": false, "reason": "not leader", "leader": false})
                .to_string(),
        ),
        Some(true) => (
            "200 OK",
            serde_json::json!({"ready": true, "fenced": false, "leader": true}).to_string(),
        ),
        None => (
            "200 OK",
            serde_json::json!({"ready": true, "fenced": false}).to_string(),
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle(
    mut stream: TcpStream,
    store: Arc<BrokerStore>,
    audit: Arc<AuditLog>,
    inbox: Option<Arc<Inbox>>,
    read_only: Arc<std::sync::atomic::AtomicBool>,
    advertise: Arc<String>,
    fence_token: Arc<Option<String>>,
    admin_token: Arc<Option<String>>,
    trace: Arc<crate::trace::TraceLog>,
    raft: Arc<std::sync::OnceLock<Arc<mq_raft::MessageRaft>>>,
    store_root: Arc<String>,
) -> std::io::Result<()> {
    let mut data = Vec::new();
    loop {
        let mut buf = [0u8; 4096];
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        data.extend_from_slice(&buf[..n]);
        let text = String::from_utf8_lossy(&data);
        if let Some(header_end) = text.find("\r\n\r\n") {
            let content_length = text
                .lines()
                .take_while(|line| !line.is_empty())
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    if key.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);
            if data.len() >= header_end + 4 + content_length {
                break;
            }
        } else if data.len() > 64 * 1024 {
            break;
        }
    }
    let request = String::from_utf8_lossy(&data);
    let mut parts = request
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let path = parts.next().unwrap_or("/");
    let admin_authorized = admin_token.as_ref().as_ref().is_none_or(|token| {
        let expected = format!("authorization: Bearer {token}");
        request
            .lines()
            .any(|line| line.eq_ignore_ascii_case(&expected))
    });

    let (status, body) = if path != "/fence" && path != "/health" && !admin_authorized {
        (
            "401 Unauthorized",
            "{\"error\":\"invalid admin token\"}".to_string(),
        )
    } else if let Some(inbox) = inbox.as_ref().filter(|_| path.starts_with("/inbox/")) {
        let pieces: Vec<&str> = path.split('/').collect();
        let group = pieces.get(2).copied().unwrap_or_default();
        let msg_id = pieces.get(3).copied().unwrap_or_default();
        if method == "POST" && !group.is_empty() && !msg_id.is_empty() {
            match inbox.check_and_mark(group, msg_id) {
                Ok(fresh) => (
                    "200 OK",
                    serde_json::json!({"duplicate": !fresh, "fresh": fresh}).to_string(),
                ),
                Err(err) => (
                    "500 Internal Server Error",
                    serde_json::json!({"error": err.to_string()}).to_string(),
                ),
            }
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad inbox request\"}".to_string(),
            )
        }
    } else if path == "/abort" && method == "GET" {
        (
            "200 OK",
            serde_json::json!({
                "aborted": store.aborted(),
                "reason": store.abort_reason(),
            })
            .to_string(),
        )
    } else if path.starts_with("/abort") && method == "POST" && path.contains("clear") {
        store.clear_abort();
        ("200 OK", serde_json::json!({"aborted": false}).to_string())
    } else if path == "/abort" && method == "POST" {
        let body = request.split("\r\n\r\n").nth(1).unwrap_or_default();
        let reason = serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|json| {
                json.get("reason")
                    .and_then(|value| value.as_str())
                    .map(str::to_string)
            })
            .filter(|reason| !reason.is_empty())
            .unwrap_or_else(|| "manual abort".to_string());
        store.abort(&reason);
        (
            "200 OK",
            serde_json::json!({"aborted": true, "reason": reason}).to_string(),
        )
    } else if path == "/checkpoint" && method == "POST" {
        match store.checkpoint() {
            Ok(()) => (
                "200 OK",
                serde_json::json!({"checkpointed": true}).to_string(),
            ),
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({"error": err.to_string()}).to_string(),
            ),
        }
    } else if path == "/fence" && method == "POST" {
        let authorized = fence_token.as_ref().as_ref().is_none_or(|token| {
            let expected = format!("authorization: Bearer {token}");
            request
                .lines()
                .any(|line| line.eq_ignore_ascii_case(&expected))
        });
        if !authorized {
            (
                "403 Forbidden",
                "{\"error\":\"invalid fence token\"}".to_string(),
            )
        } else {
            let body = request.split("\r\n\r\n").nth(1).unwrap_or_default();
            let route = serde_json::from_str::<serde_json::Value>(body)
                .ok()
                .and_then(|v| {
                    v.get("broker_addr")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                })
                .unwrap_or_default();
            let fenced = !route.is_empty() && route != *advertise;
            read_only.store(fenced, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(%route, fenced, "broker fence notification");
            (
                "200 OK",
                serde_json::json!({"fenced": fenced, "route": route}).to_string(),
            )
        }
    } else if path == "/version" {
        (
            "200 OK",
            serde_json::json!({
                "service": "mq-broker",
                "version": env!("CARGO_PKG_VERSION"),
            })
            .to_string(),
        )
    } else if path == "/traces/page" || path.starts_with("/traces/page?") {
        if method == "GET" {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let mut topic: Option<&str> = None;
            let mut limit = 50usize;
            let mut offset = 0usize;
            let mut from: Option<i64> = None;
            let mut to: Option<i64> = None;
            for pair in query.split('&') {
                if let Some((key, value)) = pair.split_once('=') {
                    match key {
                        "topic" => topic = Some(value),
                        "limit" => {
                            limit = value.parse::<usize>().unwrap_or(50).clamp(1, 500);
                        }
                        "offset" => {
                            offset = value.parse::<usize>().unwrap_or(0);
                        }
                        "from" => from = value.parse::<i64>().ok(),
                        "to" => to = value.parse::<i64>().ok(),
                        _ => {}
                    }
                }
            }
            let (total, events) = trace.page(topic, from, to, offset, limit);
            (
                "200 OK",
                serde_json::json!({
                    "total": total,
                    "offset": offset,
                    "limit": limit,
                    "events": events,
                })
                .to_string(),
            )
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad traces page request\"}".into(),
            )
        }
    } else if path == "/traces/view" || path.starts_with("/traces/view?") {
        if method == "GET" {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let mut topic: Option<&str> = None;
            let mut msg_id: Option<&str> = None;
            let mut from: Option<i64> = None;
            let mut to: Option<i64> = None;
            let mut limit = 100usize;
            for pair in query.split('&') {
                if let Some((key, value)) = pair.split_once('=') {
                    match key {
                        "topic" => topic = Some(value),
                        "msgId" => msg_id = Some(value),
                        "from" => from = value.parse().ok(),
                        "to" => to = value.parse().ok(),
                        "limit" => limit = value.parse().unwrap_or(100).min(1000),
                        _ => {}
                    }
                }
            }
            let mut contexts: Vec<crate::trace::TraceContext> = Vec::new();
            for queue in 0..store.queue_nums() {
                let Ok((messages, _, _)) = store.read(crate::trace::TRACE_TOPIC, queue, 0, 100_000)
                else {
                    continue;
                };
                for message in messages {
                    let Ok(context) =
                        serde_json::from_slice::<crate::trace::TraceContext>(&message.body)
                    else {
                        continue;
                    };
                    if from.is_some_and(|lower| context.time_stamp < lower)
                        || to.is_some_and(|upper| context.time_stamp > upper)
                    {
                        continue;
                    }
                    let beans: Vec<_> = context
                        .trace_beans
                        .iter()
                        .filter(|bean| {
                            topic.is_none_or(|wanted| bean.topic == wanted)
                                && msg_id.is_none_or(|wanted| bean.msg_id == wanted)
                        })
                        .cloned()
                        .collect();
                    if beans.is_empty() {
                        continue;
                    }
                    contexts.push(crate::trace::TraceContext {
                        trace_beans: beans,
                        ..context
                    });
                    if contexts.len() >= limit {
                        break;
                    }
                }
                if contexts.len() >= limit {
                    break;
                }
            }
            (
                "200 OK",
                serde_json::to_string(&contexts).unwrap_or_else(|_| "[]".into()),
            )
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad trace view request\"}".into(),
            )
        }
    } else if path == "/traces/4x" || path.starts_with("/traces/4x?") {
        if method == "GET" {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let mut topic: Option<&str> = None;
            let mut limit = 50usize;
            for pair in query.split('&') {
                if let Some((key, value)) = pair.split_once('=') {
                    match key {
                        "topic" => topic = Some(value),
                        "limit" => limit = value.parse().unwrap_or(50).min(1000),
                        _ => {}
                    }
                }
            }
            (
                "200 OK",
                serde_json::to_string(&trace.contexts_4x(topic, limit))
                    .unwrap_or_else(|_| "[]".into()),
            )
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad trace request\"}".into(),
            )
        }
    } else if path == "/traces" || path.starts_with("/traces?") {
        if method == "GET" {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let mut topic: Option<&str> = None;
            let mut limit = 50usize;
            let mut offset = 0usize;
            let mut from: Option<i64> = None;
            let mut to: Option<i64> = None;
            for pair in query.split('&') {
                if let Some((key, value)) = pair.split_once('=') {
                    match key {
                        "topic" => topic = Some(value),
                        "limit" => {
                            limit = value.parse::<usize>().unwrap_or(50).clamp(1, 500);
                        }
                        "offset" => offset = value.parse::<usize>().unwrap_or(0),
                        "from" => from = value.parse::<i64>().ok(),
                        "to" => to = value.parse::<i64>().ok(),
                        _ => {}
                    }
                }
            }
            let (_, events) = trace.page(topic, from, to, offset, limit);
            (
                "200 OK",
                serde_json::to_string(&events).unwrap_or_else(|_| "[]".into()),
            )
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad traces request\"}".into(),
            )
        }
    } else if let Some(msg_id) = path.strip_prefix("/trace/") {
        if method == "GET" && !msg_id.is_empty() {
            (
                "200 OK",
                serde_json::to_string(&trace.by_msg_id(msg_id)).unwrap_or_else(|_| "[]".into()),
            )
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"bad trace request\"}".into(),
            )
        }
    } else if path.starts_with("/controller/") && std::env::var("MQ_CONTROLLER_HTTP").is_ok() {
        remote_controller(path, method)
    } else if path.starts_with("/cq/compact") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut topic = String::new();
        let mut queue = 0i32;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "topic" => topic = value.to_string(),
                "queue" => queue = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        match store.compact_cq_tail(&topic, queue) {
            Ok((before, after)) => (
                "200 OK",
                serde_json::json!({"before": before, "after": after}).to_string(),
            ),
            Err(err) => (
                "400 Bad Request",
                serde_json::json!({"error": err.to_string()}).to_string(),
            ),
        }
    } else if path.starts_with("/cq/truncate") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut topic = String::new();
        let mut queue = 0i32;
        let mut entries = 0u64;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "topic" => topic = value.to_string(),
                "queue" => queue = value.parse().unwrap_or(0),
                "entries" => entries = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        match store.truncate_cq(&topic, queue, entries) {
            Ok((before, after)) => (
                "200 OK",
                serde_json::json!({"before": before, "after": after}).to_string(),
            ),
            Err(err) => (
                "400 Bad Request",
                serde_json::json!({"error": err.to_string()}).to_string(),
            ),
        }
    } else if path.starts_with("/tiered/offload") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let max_bytes = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("max_bytes="))
            .and_then(|value| value.parse::<u64>().ok());
        match tiered_offload_with_limit(&store_root, max_bytes) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path.starts_with("/tiered/messages") {
        match tiered_messages(&store_root, path) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "400 Bad Request",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path.starts_with("/tiered/evict") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let max_bytes = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("max_bytes="))
            .and_then(|value| value.parse::<u64>().ok());
        match tiered_evict_with_limit(&store_root, max_bytes) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "400 Bad Request",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path == "/tiered/list" {
        match tiered_list(&store_root) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path == "/tiered/restore" && method == "POST" {
        let body = request.split("\r\n\r\n").nth(1).unwrap_or_default();
        match tiered_restore(&store_root, body) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "400 Bad Request",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path == "/tiered/stat" {
        match tiered_stat(&store_root) {
            Ok(report) => ("200 OK", report.to_string()),
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({"error": err}).to_string(),
            ),
        }
    } else if path == "/controller/view" {
        let view_path = std::path::Path::new(store_root.as_str()).join("controller-view.json");
        match std::fs::read_to_string(view_path) {
            Ok(body) => ("200 OK", body),
            Err(_) => (
                "404 Not Found",
                "{\"error\":\"no controller view yet\"}".to_string(),
            ),
        }
    } else if path == "/controller/status" {
        let epoch_path = std::path::Path::new(store_root.as_str()).join("fence_epoch");
        let epoch = std::fs::read_to_string(epoch_path)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let fenced = read_only.load(std::sync::atomic::Ordering::Relaxed);
        let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
        let state = crate::controller::ControllerState::load(&state_path);
        (
            "200 OK",
            serde_json::json!({
                "epoch": epoch,
                "fenced": fenced,
                "advertise": *advertise,
                "controller_epoch": state.epoch,
                "master": state.master,
                "sync_state_set": state.sync_state_set,
            })
            .to_string(),
        )
    } else if path.starts_with("/controller/register") && method == "POST" {
        let addr = path
            .split_once('?')
            .and_then(|(_, query)| query.split('&').find_map(|pair| pair.strip_prefix("addr=")))
            .unwrap_or("");
        if addr.is_empty() {
            (
                "400 Bad Request",
                "{\"error\":\"addr required\"}".to_string(),
            )
        } else {
            let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
            let mut state = crate::controller::ControllerState::load(&state_path);
            state.register(addr);
            let _ = state.save(&state_path);
            (
                "200 OK",
                serde_json::json!({
                    "master": state.master,
                    "sync_state_set": state.sync_state_set,
                    "quorum": state.quorum(),
                })
                .to_string(),
            )
        }
    } else if path.starts_with("/controller/master") && method == "POST" {
        let addr = path
            .split_once('?')
            .and_then(|(_, query)| query.split('&').find_map(|pair| pair.strip_prefix("addr=")))
            .unwrap_or("");
        if addr.is_empty() {
            (
                "400 Bad Request",
                "{\"error\":\"addr required\"}".to_string(),
            )
        } else {
            let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
            let mut state = crate::controller::ControllerState::load(&state_path);
            state.set_master(addr);
            let _ = state.save(&state_path);
            (
                "200 OK",
                serde_json::json!({
                    "epoch": state.epoch,
                    "master": state.master,
                    "sync_state_set": state.sync_state_set,
                })
                .to_string(),
            )
        }
    } else if path.starts_with("/controller/heartbeat") && method == "POST" {
        let addr = path
            .split_once('?')
            .and_then(|(_, query)| query.split('&').find_map(|pair| pair.strip_prefix("addr=")))
            .unwrap_or("");
        if addr.is_empty() {
            (
                "400 Bad Request",
                "{\"error\":\"addr required\"}".to_string(),
            )
        } else {
            let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
            let mut state = crate::controller::ControllerState::load(&state_path);
            state.heartbeat(addr, mq_common::now_ms());
            let _ = state.save(&state_path);
            (
                "200 OK",
                serde_json::json!({
                    "addr": addr,
                    "alive": state.alive(mq_common::now_ms(), 10_000),
                })
                .to_string(),
            )
        }
    } else if path.starts_with("/controller/elect") && method == "POST" {
        let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
        let mut state = crate::controller::ControllerState::load(&state_path);
        let chosen = state.elect(mq_common::now_ms(), 10_000);
        match chosen {
            Some(_) => {
                let _ = state.save(&state_path);
                (
                    "200 OK",
                    serde_json::json!({
                        "epoch": state.epoch,
                        "master": state.master,
                        "sync_state_set": state.sync_state_set,
                    })
                    .to_string(),
                )
            }
            None => (
                "409 Conflict",
                "{\"error\":\"no alive broker\"}".to_string(),
            ),
        }
    } else if path == "/controller/sync-state-set" {
        let state_path = std::path::Path::new(store_root.as_str()).join("controller.json");
        let state = crate::controller::ControllerState::load(&state_path);
        (
            "200 OK",
            serde_json::json!({
                "epoch": state.epoch,
                "master": state.master,
                "sync_state_set": state.sync_state_set,
                "quorum": state.quorum(),
            })
            .to_string(),
        )
    } else if path == "/controller/fence" && method == "POST" {
        let epoch_path = std::path::Path::new(store_root.as_str()).join("fence_epoch");
        let epoch = std::fs::read_to_string(&epoch_path)
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        let _ = std::fs::write(&epoch_path, epoch.to_string());
        read_only.store(true, std::sync::atomic::Ordering::Relaxed);
        (
            "200 OK",
            serde_json::json!({ "epoch": epoch, "fenced": true }).to_string(),
        )
    } else if path == "/controller/unfence" && method == "POST" {
        read_only.store(false, std::sync::atomic::Ordering::Relaxed);
        ("200 OK", serde_json::json!({ "fenced": false }).to_string())
    } else if path == "/raft/state" {
        let messages = if let Some(raft) = raft.get() {
            Some(raft.messages().await.len())
        } else {
            None
        };
        let members = raft.get().map(|raft| raft.members());
        let leader = raft.get().and_then(|raft| raft.leader());
        let last_applied = raft.get().and_then(|raft| raft.last_applied());
        let last_log_index = raft.get().and_then(|raft| raft.last_log_index());
        let total_messages = raft.get().map(|raft| raft.total_messages());
        let initialized = members.as_ref().is_some_and(|members| !members.is_empty());
        let (apply_batches, apply_messages, apply_micros) = crate::server::raft_apply_stats();
        let (apply_max_us, apply_slow, leader_changes) = crate::server::raft_health_stats();
        let (persist_us, register_us, dedup_us, index_us, cq_us, phase_batches) =
            crate::store::apply_phase_stats();
        let (index_queries, index_query_us) = crate::store::index_query_stats();
        let (index_maps_us, index_log_us, index_file_us) = crate::store::index_breakdown_stats();
        let (index_msg_map_us, index_physical_map_us, index_map_lock_us) =
            crate::store::index_map_stats();
        let (msg_index_queries, msg_index_query_us) = crate::store::msg_index_query_stats();
        let (writer_encode_us, writer_write_us) = crate::store::writer_phase_stats();
        let index_log_pending = crate::store::index_log_pending();
        let (writer_send_us, writer_recv_us) = crate::store::writer_wait_stats();
        let (writer_batch_calls, writer_batch_jobs) = crate::store::writer_batch_stats();
        let (append_writer_us, append_register_us) = crate::store::append_phase_stats();
        let (append_cq_us, append_dedup_us) = crate::store::append_subphase_stats();
        let (rpc_connect_us, rpc_exchange_us) = mq_raft::rpc_stats();
        let (read_calls, read_frames) = crate::server::read_batch_stats();
        (
            "200 OK",
            serde_json::json!({
                "initialized": initialized,
                "messages": messages,
                "members": members,
                "leader": leader,
                "last_applied": last_applied,
                "last_log_index": last_log_index,
                "total_messages": total_messages,
                "read_calls": read_calls,
                "read_frames": read_frames,
                "apply_batches": apply_batches,
                "apply_messages": apply_messages,
                "apply_micros": apply_micros,
                "apply_max_us": apply_max_us,
                "apply_slow": apply_slow,
                "leader_changes": leader_changes,
                "persist_us": persist_us,
                "register_us": register_us,
                "dedup_us": dedup_us,
                "index_us": index_us,
                "cq_us": cq_us,
                "phase_batches": phase_batches,
                "index_queries": index_queries,
                "index_query_us": index_query_us,
                "index_maps_us": index_maps_us,
                "index_msg_map_us": index_msg_map_us,
                "index_physical_map_us": index_physical_map_us,
                "index_map_lock_us": index_map_lock_us,
                "index_log_us": index_log_us,
                "index_file_us": index_file_us,
                "msg_index_queries": msg_index_queries,
                "msg_index_query_us": msg_index_query_us,
                "writer_encode_us": writer_encode_us,
                "writer_write_us": writer_write_us,
                "index_log_pending": index_log_pending,
                "writer_send_us": writer_send_us,
                "writer_recv_us": writer_recv_us,
                "writer_batch_calls": writer_batch_calls,
                "writer_batch_jobs": writer_batch_jobs,
                "append_writer_us": append_writer_us,
                "append_register_us": append_register_us,
                "append_cq_us": append_cq_us,
                "append_dedup_us": append_dedup_us,
                "rpc_connect_us": rpc_connect_us,
                "rpc_exchange_us": rpc_exchange_us,
            })
            .to_string(),
        )
    } else if path.starts_with("/groups/reset-offset-by-time") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut group = String::new();
        let mut topic = String::new();
        let mut timestamp = 0i64;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "group" => group = value.to_string(),
                "topic" => topic = value.to_string(),
                "timestamp" => timestamp = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        if group.is_empty() || topic.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "group and topic are required"}).to_string(),
            )
        } else {
            let messages = store
                .query_by_time(timestamp, i64::MAX, 100_000)
                .unwrap_or_default();
            let mut first_offset = std::collections::HashMap::new();
            for message in messages.iter().filter(|message| message.topic == topic) {
                first_offset
                    .entry(message.queue_id)
                    .or_insert(message.queue_offset);
            }
            let mut offsets = std::collections::BTreeMap::new();
            for queue in 0..store.queue_nums() {
                let offset = first_offset
                    .get(&queue)
                    .copied()
                    .unwrap_or_else(|| store.max_offset(&topic, queue));
                store.update_offset(&group, &topic, queue, offset);
                offsets.insert(queue.to_string(), offset);
            }
            (
                "200 OK",
                serde_json::json!({"group": group, "topic": topic, "offsets": offsets}).to_string(),
            )
        }
    } else if path.starts_with("/groups/delete-subscription") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut group = String::new();
        let mut topic = String::new();
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "group" => group = value.to_string(),
                "topic" => topic = value.to_string(),
                _ => {}
            }
        }
        if group.is_empty() || topic.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "group and topic are required"}).to_string(),
            )
        } else {
            let removed = store.remove_subscription(&group, &topic).is_some();
            (
                "200 OK",
                serde_json::json!({"removed": removed, "group": group, "topic": topic}).to_string(),
            )
        }
    } else if path.starts_with("/topics/time-span") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let topic = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("topic="))
            .unwrap_or("");
        if topic.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "topic is required"}).to_string(),
            )
        } else {
            let mut spans = Vec::new();
            for queue in 0..store.queue_nums() {
                let min_offset = store.min_offset(topic, queue);
                let max_offset = store.max_offset(topic, queue);
                let mut min_ts = 0i64;
                let mut max_ts = 0i64;
                if let Ok((messages, _, _)) = store.read(topic, queue, min_offset, 1) {
                    if let Some(message) = messages.first() {
                        min_ts = message.store_timestamp;
                    }
                }
                if max_offset > min_offset {
                    if let Ok((messages, _, _)) = store.read(topic, queue, max_offset - 1, 1) {
                        if let Some(message) = messages.first() {
                            max_ts = message.store_timestamp;
                        }
                    }
                }
                spans.push(serde_json::json!({
                    "queue": queue,
                    "min_timestamp": min_ts,
                    "max_timestamp": max_ts,
                }));
            }
            (
                "200 OK",
                serde_json::json!({"topic": topic, "spans": spans}).to_string(),
            )
        }
    } else if path.starts_with("/groups/accumulation") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut group = String::new();
        let mut topics: Vec<String> = Vec::new();
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "group" => group = value.to_string(),
                "topics" => {
                    topics = value
                        .split(',')
                        .filter(|topic| !topic.is_empty())
                        .map(str::to_string)
                        .collect()
                }
                _ => {}
            }
        }
        if topics.is_empty() && !group.is_empty() {
            topics = store
                .subscriptions_for_group(&group)
                .into_iter()
                .map(|(topic, _, _)| topic)
                .collect();
        }
        let mut table = serde_json::Map::new();
        for topic in topics {
            let mut ready = 0i64;
            for queue in 0..store.queue_nums() {
                ready += (store.max_offset(&topic, queue)
                    - store.query_offset(&group, &topic, queue))
                .max(0);
            }
            table.insert(
                topic,
                serde_json::json!({
                    "ready_messages": ready,
                    "inflight_messages": 0,
                    "accumulation": ready,
                }),
            );
        }
        (
            "200 OK",
            serde_json::json!({"group": group, "topics": table}).to_string(),
        )
    } else if path.starts_with("/groups/offset") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut group = String::new();
        let mut topic = String::new();
        let mut queue = 0i32;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "group" => group = value.to_string(),
                "topic" => topic = value.to_string(),
                "queue" => queue = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        if group.is_empty() || topic.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "group and topic are required"}).to_string(),
            )
        } else {
            (
                "200 OK",
                serde_json::json!({
                    "group": group,
                    "topic": topic,
                    "queue": queue,
                    "offset": store.query_offset(&group, &topic, queue),
                    "max_offset": store.max_offset(&topic, queue),
                })
                .to_string(),
            )
        }
    } else if path.starts_with("/groups/reset-offset") && method == "POST" {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut group = String::new();
        let mut topic = String::new();
        let mut queue = 0i32;
        let mut offset = 0i64;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "group" => group = value.to_string(),
                "topic" => topic = value.to_string(),
                "queue" => queue = value.parse().unwrap_or(0),
                "offset" => offset = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        if group.is_empty() || topic.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "group and topic are required"}).to_string(),
            )
        } else {
            store.update_offset(&group, &topic, queue, offset);
            (
                "200 OK",
                serde_json::json!({
                    "group": group,
                    "topic": topic,
                    "queue": queue,
                    "offset": store.query_offset(&group, &topic, queue),
                })
                .to_string(),
            )
        }
    } else if path.starts_with("/groups/subscriptions") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let group = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("group="))
            .unwrap_or("");
        let subscriptions: Vec<_> = store
            .subscriptions_for_group(group)
            .into_iter()
            .map(|(topic, sub_string, expression_type)| {
                serde_json::json!({
                    "topic": topic,
                    "sub_string": sub_string,
                    "expression_type": expression_type,
                })
            })
            .collect();
        (
            "200 OK",
            serde_json::json!({"group": group, "subscriptions": subscriptions}).to_string(),
        )
    } else if path.starts_with("/messages/verify") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut topic = String::new();
        let mut msg_id = String::new();
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "topic" => topic = value.to_string(),
                "msg_id" => msg_id = value.to_string(),
                _ => {}
            }
        }
        if topic.is_empty() || msg_id.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "topic and msg_id are required"}).to_string(),
            )
        } else {
            let found = store
                .message_by_id(&msg_id)
                .is_some_and(|message| message.topic == topic);
            (
                "200 OK",
                serde_json::json!({"found": found, "topic": topic, "msg_id": msg_id}).to_string(),
            )
        }
    } else if path.starts_with("/messages/query") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut topic = String::new();
        let mut key = String::new();
        let mut max = 32usize;
        for pair in query.split('&') {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            match name {
                "topic" => topic = value.to_string(),
                "key" => key = value.to_string(),
                "max" => max = value.parse().unwrap_or(32),
                _ => {}
            }
        }
        if topic.is_empty() || key.is_empty() {
            (
                "400 Bad Request",
                serde_json::json!({"error": "topic and key are required"}).to_string(),
            )
        } else {
            match store.query_by_key(&topic, &key, max) {
                Ok(messages) => (
                    "200 OK",
                    serde_json::json!({
                        "count": messages.len(),
                        "messages": messages.iter().map(|msg| serde_json::json!({
                            "msg_id": msg.msg_id,
                            "topic": msg.topic,
                            "queue_id": msg.queue_id,
                            "queue_offset": msg.queue_offset,
                            "physical_offset": msg.physical_offset,
                            "born_timestamp": msg.born_timestamp,
                            "properties": msg.properties,
                            "body": String::from_utf8_lossy(&msg.body),
                        })).collect::<Vec<_>>()
                    })
                    .to_string(),
                ),
                Err(err) => (
                    "500 Internal Server Error",
                    serde_json::json!({"error": err.to_string()}).to_string(),
                ),
            }
        }
    } else if path == "/stats" {
        let (topics, queues, messages, bytes) = store.stats();
        (
            "200 OK",
            serde_json::json!({
                "topics": topics,
                "queues": queues,
                "messages": messages,
                "body_bytes": bytes,
                "commitlog_bytes": store.commitlog_bytes(),
                "pending_half": store.pending_count(),
                "op_records": store.op_count(),
                "retained_dropped": store.retained_dropped(),
                "read_only": read_only.load(std::sync::atomic::Ordering::Relaxed),
                "topics_detail": store
                    .topic_stats()
                    .into_iter()
                    .map(|(topic, messages, body_bytes)| {
                        serde_json::json!({
                            "topic": topic,
                            "messages": messages,
                            "body_bytes": body_bytes,
                        })
                    })
                    .collect::<Vec<_>>(),
            })
            .to_string(),
        )
    } else if path == "/dledger" {
        let mut status = serde_json::json!({"enabled": false});
        if let Ok(entries) = std::fs::read_dir(store_root.as_str()) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with("dledger-") && name.ends_with(".json") {
                    if let Ok(text) = std::fs::read_to_string(entry.path()) {
                        if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                            status = serde_json::json!({
                                "enabled": true,
                                "file": name,
                                "leader": json["controller"]["leader"],
                                "epoch": json["controller"]["epoch"],
                                "dledgerTerm": json["dledger_term"],
                                "votedFor": json["dledger_voted"],
                                "raftTerm": json["raft"]["term"],
                                "lastIndex": json["raft"]["log"]
                                    .as_array()
                                    .map(|log| log.len())
                                    .unwrap_or(0),
                            });
                            break;
                        }
                    }
                }
            }
        }
        ("200 OK", status.to_string())
    } else if path == "/replica" {
        (
            "200 OK",
            serde_json::json!({"acked": store.replica_acked()}).to_string(),
        )
    } else if path == "/tx/op" || path.starts_with("/tx/op?") {
        let limit = path
            .split_once('?')
            .and_then(|(_, query)| {
                query
                    .split('&')
                    .find_map(|pair| pair.strip_prefix("limit="))
            })
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1000)
            .min(10_000);
        let messages = store
            .read(mq_txn::OP_TOPIC, 0, 0, limit)
            .map(|(messages, _, _)| messages)
            .unwrap_or_default();
        (
            "200 OK",
            serde_json::json!({
                "count": messages.len(),
                "messages": messages.iter().map(|msg| serde_json::json!({
                    "msg_id": msg.msg_id,
                    "body": String::from_utf8_lossy(&msg.body),
                    "properties": msg.properties,
                })).collect::<Vec<_>>()
            })
            .to_string(),
        )
    } else if path.starts_with("/tx/") {
        let pieces: Vec<&str> = path.split('/').collect();
        // ["", "tx", id, "commit"|"rollback"]
        let id = pieces.get(2).copied().unwrap_or_default();
        let action = pieces.get(3).copied().unwrap_or_default();
        if method == "POST" && !id.is_empty() {
            match action {
                "commit" => match store.commit_half(id, id) {
                    Ok(Some(_)) => {
                        audit.write("tx.commit.admin", serde_json::json!({"tx_id": id}));
                        ("200 OK", serde_json::json!({"committed": true}).to_string())
                    }
                    Ok(None) => (
                        "404 Not Found",
                        serde_json::json!({"error": "tx not found"}).to_string(),
                    ),
                    Err(err) => (
                        "500 Internal Server Error",
                        serde_json::json!({"error": err.to_string()}).to_string(),
                    ),
                },
                "rollback" => {
                    let ok = store.rollback_half(id, id);
                    if ok {
                        audit.write("tx.rollback.admin", serde_json::json!({"tx_id": id}));
                    }
                    (
                        if ok { "200 OK" } else { "404 Not Found" },
                        serde_json::json!({"rolled_back": ok}).to_string(),
                    )
                }
                _ => (
                    "400 Bad Request",
                    "{\"error\":\"unknown action\"}".to_string(),
                ),
            }
        } else {
            (
                "405 Method Not Allowed",
                "{\"error\":\"POST required\"}".to_string(),
            )
        }
    } else if path.starts_with("/tx") {
        (
            "200 OK",
            serde_json::to_string(&store.pending_half()).unwrap_or_else(|_| "[]".to_string()),
        )
    } else if path.starts_with("/raft/add") {
        if method != "POST" {
            (
                "405 Method Not Allowed",
                "{\"error\":\"POST required\"}".to_string(),
            )
        } else {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let mut node = None;
            let mut addr = None;
            for part in query.split('&') {
                if let Some((k, v)) = part.split_once('=') {
                    if k == "node" {
                        node = v.parse::<u64>().ok();
                    } else if k == "addr" {
                        addr = Some(v.to_string());
                    }
                }
            }
            match (node, addr, raft.get()) {
                (Some(node), Some(addr), Some(raft)) => {
                    if !raft.is_leader() {
                        ("409 Conflict", "{\"error\":\"not leader\"}".to_string())
                    } else {
                        match raft.add_node(node, addr).await {
                            Ok(()) => ("200 OK", serde_json::json!({"added": node}).to_string()),
                            Err(err) => (
                                "500 Internal Server Error",
                                serde_json::json!({"error": err}).to_string(),
                            ),
                        }
                    }
                }
                _ => (
                    "400 Bad Request",
                    "{\"error\":\"node and addr required\"}".to_string(),
                ),
            }
        }
    } else if path.starts_with("/raft/remove") {
        if method != "POST" {
            (
                "405 Method Not Allowed",
                "{\"error\":\"POST required\"}".to_string(),
            )
        } else {
            let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
            let node = query
                .split('&')
                .find_map(|part| part.strip_prefix("node="))
                .and_then(|value| value.parse::<u64>().ok());
            match (node, raft.get()) {
                (Some(node), Some(raft)) => {
                    if !raft.is_leader() {
                        ("409 Conflict", "{\"error\":\"not leader\"}".to_string())
                    } else {
                        match raft.remove_node(node).await {
                            Ok(()) => ("200 OK", serde_json::json!({"removed": node}).to_string()),
                            Err(err) => (
                                "500 Internal Server Error",
                                serde_json::json!({"error": err}).to_string(),
                            ),
                        }
                    }
                }
                _ => (
                    "400 Bad Request",
                    "{\"error\":\"node required\"}".to_string(),
                ),
            }
        }
    } else if path == "/snapshot" {
        if method != "POST" {
            (
                "405 Method Not Allowed",
                "{\"error\":\"POST required\"}".to_string(),
            )
        } else if let Some(raft) = raft.get() {
            match raft.snapshot_now().await {
                Ok(()) => ("200 OK", "{\"snapshot\":true}".to_string()),
                Err(err) => (
                    "500 Internal Server Error",
                    serde_json::json!({"error": err}).to_string(),
                ),
            }
        } else {
            (
                "400 Bad Request",
                "{\"error\":\"raft not enabled\"}".to_string(),
            )
        }
    } else if path == "/compact" {
        if method != "POST" {
            (
                "405 Method Not Allowed",
                "{\"error\":\"POST required\"}".to_string(),
            )
        } else {
            match store.compact_now() {
                Ok(()) => ("200 OK", "{\"compacted\":true}".to_string()),
                Err(err) => (
                    "500 Internal Server Error",
                    serde_json::json!({"error": err.to_string()}).to_string(),
                ),
            }
        }
    } else if path == "/config" {
        // R754: runtime overrides accepted by UPDATE_BROKER_CONFIG (25).
        let overrides = crate::server::broker_config_overrides_snapshot();
        let body = serde_json::json!({
            "storeRoot": store.root().display().to_string(),
            "overrides": overrides,
        });
        ("200 OK", body.to_string())
    } else if path == "/index/query" || path.starts_with("/index/query?") {
        let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
        let mut topic = String::new();
        let mut key = String::new();
        let mut from = 0i64;
        let mut to = i64::MAX;
        let mut limit = 100usize;
        let mut offset = 0usize;
        for pair in query.split('&') {
            let mut it = pair.splitn(2, '=');
            let name = it.next().unwrap_or("");
            let value = it.next().unwrap_or("");
            match name {
                "topic" => topic = value.to_string(),
                "key" => key = value.to_string(),
                "from" => from = value.parse().unwrap_or(0),
                "to" => to = value.parse().unwrap_or(i64::MAX),
                "limit" => limit = value.parse().unwrap_or(100).min(1000),
                "offset" => offset = value.parse().unwrap_or(0).min(100_000),
                _ => {}
            }
        }
        let fetch = offset.saturating_add(limit);
        let result = if !key.is_empty() && !topic.is_empty() {
            store.query_by_key(&topic, &key, fetch)
        } else {
            store.query_by_time(from, to, fetch)
        };
        match result {
            Ok(messages) => {
                let page: Vec<_> = messages.iter().skip(offset).take(limit).collect();
                (
                    "200 OK",
                    serde_json::json!({
                        "count": page.len(),
                        "offset": offset,
                        "limit": limit,
                        "messages": page.iter().map(|msg| serde_json::json!({
                            "msg_id": msg.msg_id,
                            "topic": msg.topic,
                            "queue_id": msg.queue_id,
                            "queue_offset": msg.queue_offset,
                            "physical_offset": msg.physical_offset,
                            "born_timestamp": msg.born_timestamp,
                            "properties": msg.properties,
                        })).collect::<Vec<_>>()
                    })
                    .to_string(),
                )
            }
            Err(err) => (
                "500 Internal Server Error",
                serde_json::json!({"error": err.to_string()}).to_string(),
            ),
        }
    } else if path.starts_with("/ready") {
        // Readiness reflects whether this broker should receive traffic: a
        // fenced (read-only) broker or a Raft follower must be taken out of the
        // Service endpoints even though the process is still alive.
        let fenced = read_only.load(std::sync::atomic::Ordering::Relaxed);
        let leader = raft.get().map(|raft| raft.is_leader());
        readiness(fenced, leader)
    } else if path.starts_with("/health") {
        ("200 OK", "ok".to_string())
    } else {
        ("404 Not Found", "not found".to_string())
    };

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await
}

/// Optional external controller base URL (`MQ_CONTROLLER_HTTP`).
/// 可选外部 controller 地址（`MQ_CONTROLLER_HTTP`）。
fn remote_controller(path: &str, _method: &str) -> (&'static str, String) {
    let base = std::env::var("MQ_CONTROLLER_HTTP").unwrap_or_default();
    let cluster = std::env::var("MQ_CONTROLLER_CLUSTER").unwrap_or_else(|_| "default".to_string());
    let addr = path
        .split_once('?')
        .and_then(|(_, query)| query.split('&').find_map(|pair| pair.strip_prefix("addr=")))
        .unwrap_or("");
    let (method, endpoint, body) = if path.starts_with("/controller/register") {
        (
            "POST",
            "/register",
            serde_json::json!({"cluster": cluster, "broker": addr}).to_string(),
        )
    } else if path.starts_with("/controller/heartbeat") {
        (
            "POST",
            "/heartbeat",
            serde_json::json!({"cluster": cluster, "broker": addr}).to_string(),
        )
    } else if path.starts_with("/controller/elect") {
        (
            "POST",
            "/elect",
            serde_json::json!({
                "cluster": cluster,
                "broker": addr,
                "epoch": mq_common::now_ms(),
            })
            .to_string(),
        )
    } else if path == "/controller/status" || path == "/controller/view" {
        ("GET", "/leader", String::new())
    } else {
        return ("404 Not Found", "{\"error\":\"not found\"}".to_string());
    };
    match controller_http(&base, method, endpoint, &body) {
        Ok((status, body)) => {
            let status = if status.contains(" 200 ") {
                "200 OK"
            } else if status.contains(" 409 ") {
                "409 Conflict"
            } else if status.contains(" 404 ") {
                "404 Not Found"
            } else {
                "502 Bad Gateway"
            };
            (status, body)
        }
        Err(err) => (
            "502 Bad Gateway",
            serde_json::json!({"error": err}).to_string(),
        ),
    }
}

/// Minimal blocking HTTP client for the controller proxy.
/// controller 代理的最小阻塞 HTTP 客户端。
pub(crate) fn controller_http(
    base: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Result<(String, String), String> {
    let host = base
        .strip_prefix("http://")
        .ok_or_else(|| "MQ_CONTROLLER_HTTP must start with http://".to_string())?;
    let mut stream = std::net::TcpStream::connect(host).map_err(|err| err.to_string())?;
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .map_err(|err| err.to_string())?;
    use std::io::{Read, Write};
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .map_err(|err| err.to_string())?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| err.to_string())?;
    let text = String::from_utf8_lossy(&raw).to_string();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    Ok((
        head.lines().next().unwrap_or("500").to_string(),
        body.to_string(),
    ))
}

/// Tiered offload root (`MQ_TIERED_ROOT` or `<store>/tiered`).
/// 分层存储根目录（`MQ_TIERED_ROOT` 或 `<store>/tiered`）。
fn tiered_root(store_root: &str) -> std::path::PathBuf {
    std::env::var("MQ_TIERED_ROOT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::Path::new(store_root).join("tiered"))
}

/// Copy local commitlog segment files into the tiered provider. This is a
/// snapshot/admin offload: the local store keeps serving reads, so it is safe to
/// re-run and does not delete local data.
/// 把本地 commitlog 段文件复制到分层 provider。当前是快照/管理式下沉：本地存储继续
/// 提供读取，因此可重复执行且不会删除本地数据。
/// Offload closed segments, optionally stopping once `limit` bytes have been
/// copied in this round (cold-data flow control).
/// 下沉已关闭段；可选在本轮复制达到 `limit` 字节后停止（冷数据流控）。
pub(crate) fn tiered_offload_with_limit(
    store_root: &str,
    limit: Option<u64>,
) -> Result<serde_json::Value, String> {
    use mq_tiered::{PosixTieredStore, TieredStore};
    let root = std::path::Path::new(store_root);
    let store = PosixTieredStore::new(tiered_root(store_root)).map_err(|err| err.to_string())?;
    let mut offloaded = 0u64;
    let mut skipped = 0u64;
    let mut bytes = 0u64;
    let entries = std::fs::read_dir(root).map_err(|err| err.to_string())?;
    let mut limited = false;
    'outer: for entry in entries {
        let entry = entry.map_err(|err| err.to_string())?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let dir_name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string();
        if !dir_name.starts_with("commitlog-") {
            continue;
        }
        for file in std::fs::read_dir(&path).map_err(|err| err.to_string())? {
            let file = file.map_err(|err| err.to_string())?;
            let file_path = file.path();
            if !file_path.is_file() {
                continue;
            }
            let file_name = file_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default();
            let key = format!("{dir_name}-{file_name}");
            if store.contains(&key) {
                skipped += 1;
                continue;
            }
            let data = std::fs::read(&file_path).map_err(|err| err.to_string())?;
            if let Some(limit) = limit {
                if bytes >= limit {
                    limited = true;
                    break 'outer;
                }
                if bytes + data.len() as u64 > limit {
                    limited = true;
                    continue;
                }
            }
            store.put(&key, &data).map_err(|err| err.to_string())?;
            bytes += data.len() as u64;
            offloaded += 1;
        }
    }
    Ok(serde_json::json!({
        "offloaded": offloaded,
        "skipped": skipped,
        "bytes": bytes,
        "limited": limited,
    }))
}

/// Decode messages from one tiered segment for cold-read verification.
/// 解码单个分层段中的消息，用于冷读校验。
fn tiered_messages(store_root: &str, path: &str) -> Result<serde_json::Value, String> {
    use mq_tiered::{PosixTieredStore, TieredStore};
    let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
    let mut key = String::new();
    let mut max = 100usize;
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        match name {
            "key" => key = value.to_string(),
            "max" => max = value.parse().unwrap_or(100).min(10_000),
            _ => {}
        }
    }
    if key.is_empty() {
        return Err("key is required".to_string());
    }
    let store = PosixTieredStore::new(tiered_root(store_root)).map_err(|err| err.to_string())?;
    let bytes = store.get(&key).map_err(|err| err.to_string())?;
    let messages = mq_store::decode_segment(&bytes).map_err(|err| err.to_string())?;
    let messages: Vec<serde_json::Value> = messages
        .into_iter()
        .take(max)
        .map(|message| {
            serde_json::json!({
                "msgId": message.msg_id,
                "topic": message.topic,
                "queueId": message.queue_id,
                "queueOffset": message.queue_offset,
                "body": String::from_utf8_lossy(&message.body),
            })
        })
        .collect();
    Ok(serde_json::json!({
        "key": key,
        "count": messages.len(),
        "messages": messages,
    }))
}

/// Delete locally closed commitlog segments that already have an identical
/// tiered copy. The newest segment per shard is never evicted, and the endpoint
/// requires MQ_TIERED_ALLOW_EVICT=1.
/// 删除已有相同分层副本的本地已关闭段；每 shard 最新段永不删除；需
/// MQ_TIERED_ALLOW_EVICT=1。
/// Evict tiered-backed closed segments, optionally stopping after `limit` bytes.
/// 淘汰分层已关闭段；可选在达到 `limit` 字节后停止。
pub(crate) fn tiered_evict_with_limit(
    store_root: &str,
    limit: Option<u64>,
) -> Result<serde_json::Value, String> {
    use mq_tiered::{PosixTieredStore, TieredStore};
    if !matches!(
        std::env::var("MQ_TIERED_ALLOW_EVICT").as_deref(),
        Ok("1") | Ok("true")
    ) {
        return Err("eviction disabled; set MQ_TIERED_ALLOW_EVICT=1".to_string());
    }
    let root = std::path::Path::new(store_root);
    let min_age_ms = std::env::var("MQ_TIERED_EVICT_MIN_AGE_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let store = PosixTieredStore::new(tiered_root(store_root)).map_err(|err| err.to_string())?;
    let mut evicted = 0u64;
    let mut bytes = 0u64;
    let mut skipped = 0u64;
    let mut limited = false;
    'outer: for entry in std::fs::read_dir(root).map_err(|err| err.to_string())? {
        let entry = entry.map_err(|err| err.to_string())?;
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let dir_name = dir
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string();
        if !dir_name.starts_with("commitlog-") {
            continue;
        }
        let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(&dir)
            .map_err(|err| err.to_string())?
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path.is_file())
            .collect();
        files.sort();
        // Keep the newest segment in each shard.
        let Some((_active, closed)) = files.split_last() else {
            continue;
        };
        for file in closed {
            let Some(name) = file.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let key = format!("{dir_name}-{name}");
            let size = file.metadata().map(|meta| meta.len()).unwrap_or(0);
            if !store.contains(&key) {
                skipped += 1;
                continue;
            }
            if let Ok(tiered_bytes) = store.get(&key) {
                if tiered_bytes.len() as u64 != size {
                    skipped += 1;
                    continue;
                }
            }
            if min_age_ms > 0 {
                let age = file
                    .metadata()
                    .and_then(|meta| meta.modified())
                    .ok()
                    .and_then(|modified| modified.elapsed().ok())
                    .map(|elapsed| elapsed.as_millis() as u64)
                    .unwrap_or(0);
                if age < min_age_ms {
                    skipped += 1;
                    continue;
                }
            }
            if let Some(limit) = limit {
                if bytes >= limit {
                    limited = true;
                    break 'outer;
                }
                if bytes + size > limit {
                    limited = true;
                    continue;
                }
            }
            std::fs::remove_file(file).map_err(|err| err.to_string())?;
            evicted += 1;
            bytes += size;
        }
    }
    Ok(serde_json::json!({
        "evicted": evicted,
        "bytes": bytes,
        "skipped": skipped,
        "limited": limited,
    }))
}

/// List tiered segments with sizes.
/// 列出分层存储段及大小。
fn tiered_list(store_root: &str) -> Result<serde_json::Value, String> {
    let root = tiered_root(store_root);
    let mut keys = Vec::new();
    if root.exists() {
        for entry in std::fs::read_dir(&root).map_err(|err| err.to_string())? {
            let entry = entry.map_err(|err| err.to_string())?;
            if !entry.path().is_file() {
                continue;
            }
            keys.push(serde_json::json!({
                "key": entry.file_name().to_string_lossy(),
                "bytes": entry.metadata().map(|meta| meta.len()).unwrap_or(0),
            }));
        }
    }
    Ok(serde_json::json!({ "keys": keys }))
}

/// Restore one `commitlog-<shard>-<name>` segment back into `<store>/commitlog-<shard>/<name>`.
/// 将一个 `commitlog-<shard>-<name>` 段恢复到本地 commitlog 目录。
fn tiered_restore(store_root: &str, body: &str) -> Result<serde_json::Value, String> {
    use mq_tiered::{PosixTieredStore, TieredStore};
    let request: serde_json::Value = serde_json::from_str(body).map_err(|err| err.to_string())?;
    let key = request
        .get("key")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let rest = key
        .strip_prefix("commitlog-")
        .ok_or_else(|| "key must start with commitlog-".to_string())?;
    let (shard, name) = rest
        .split_once('-')
        .ok_or_else(|| "key must be commitlog-<shard>-<name>".to_string())?;
    if shard.parse::<u32>().is_err() || name.parse::<u64>().is_err() {
        return Err("shard/name must be numeric".to_string());
    }
    let store = PosixTieredStore::new(tiered_root(store_root)).map_err(|err| err.to_string())?;
    let data = store.get(key).map_err(|err| err.to_string())?;
    let dir = std::path::Path::new(store_root).join(format!("commitlog-{shard}"));
    std::fs::create_dir_all(&dir).map_err(|err| err.to_string())?;
    let path = dir.join(name);
    let tmp = path.with_extension("restore.tmp");
    std::fs::write(&tmp, &data).map_err(|err| err.to_string())?;
    std::fs::rename(&tmp, &path).map_err(|err| err.to_string())?;
    Ok(serde_json::json!({
        "restored": true,
        "key": key,
        "path": path.to_string_lossy(),
        "bytes": data.len(),
    }))
}

/// Tiered store statistics (segment count and bytes)./// Tiered store statistics (segment count and bytes).
/// 分层存储统计（段数与字节数）。
fn tiered_stat(store_root: &str) -> Result<serde_json::Value, String> {
    let root = tiered_root(store_root);
    let mut segments = 0u64;
    let mut bytes = 0u64;
    if root.exists() {
        for entry in std::fs::read_dir(&root).map_err(|err| err.to_string())? {
            let entry = entry.map_err(|err| err.to_string())?;
            if entry.path().is_file() {
                segments += 1;
                bytes += entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            }
        }
    }
    Ok(serde_json::json!({
        "segments": segments,
        "bytes": bytes,
        "root": root.to_string_lossy(),
    }))
}

#[cfg(test)]
mod tests {
    use super::readiness;

    #[test]
    fn readiness_reflects_fencing_and_raft_leadership() {
        let (status, body) = readiness(true, None);
        assert_eq!(status, "503 Service Unavailable");
        assert!(body.contains("fenced"), "body: {body}");

        let (status, body) = readiness(false, Some(false));
        assert_eq!(status, "503 Service Unavailable");
        assert!(body.contains("not leader"), "body: {body}");

        let (status, body) = readiness(false, Some(true));
        assert_eq!(status, "200 OK");
        assert!(body.contains("\"leader\":true"), "body: {body}");

        // Without Raft (non-replicated broker) readiness stays true.
        let (status, body) = readiness(false, None);
        assert_eq!(status, "200 OK");
        assert!(body.contains("\"ready\":true"), "body: {body}");
    }
}
