//! RocketMQ-compatible NameServer.
//!
//! Brokers register through `REGISTER_BROKER` (the same request doubles as the
//! 30s heartbeat in RocketMQ) and `UNREGISTER_BROKER` removes them; route
//! lookups answer from the registry. When nothing has registered, the static
//! `--broker-addr` route keeps the single-node demo working.

use bytes::BytesMut;
use mq_common::Result as MqResult;
use mq_protocol::request_code;
use mq_protocol::response_code;
use mq_protocol::route::{BrokerData, QueueData, TopicRouteData};
use mq_protocol::{decode_frame, RemotingCommand};
use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::{BrokerRoute, RouteTable};

#[derive(Clone, Debug)]
pub struct NameServerConfig {
    pub listen: SocketAddr,
    pub cluster: String,
    pub broker_name: String,
    pub broker_addr: Arc<RwLock<String>>,
    pub queues: i32,
    pub topics: Arc<RwLock<HashSet<String>>>,
    /// Brokers registered over the Remoting protocol (empty = static fallback).
    pub routes: Arc<RouteTable>,
    pub admin_listen: Option<SocketAddr>,
    pub broker_epoch: Arc<RwLock<u64>>,
    pub fence_notify: Arc<Vec<String>>,
    pub fence_token: Option<String>,
    pub admin_token: Option<String>,
    pub route_file: Option<std::path::PathBuf>,
    /// Brokers that stop re-registering are pruned after this many ms.
    pub broker_ttl_ms: i64,
    pub controller_file: std::path::PathBuf,
    pub controller_ttl_ms: i64,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub tls_client_ca: Option<String>,
    /// Runtime config overrides managed through 318/319.
    pub overrides: Arc<RwLock<BTreeMap<String, String>>>,
}

/// Where 318/319 overrides are persisted: next to the route/controller file.
fn overrides_path(config: &NameServerConfig) -> Option<std::path::PathBuf> {
    config
        .route_file
        .as_ref()
        .and_then(|path| path.parent().map(|dir| dir.join("namesrv-overrides.json")))
        .or_else(|| {
            config
                .controller_file
                .parent()
                .map(|dir| dir.join("namesrv-overrides.json"))
        })
}

pub async fn run(config: NameServerConfig) -> std::io::Result<()> {
    let listener = TcpListener::bind(config.listen).await?;
    let tls_acceptor = build_tls_acceptor(&config)?;
    if let Some(path) = overrides_path(&config) {
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(loaded) = serde_json::from_slice::<BTreeMap<String, String>>(&bytes) {
                config.overrides.write().unwrap().extend(loaded);
            }
        }
    }
    let state = Arc::new(config);
    if let Some(addr) = state.admin_listen {
        let admin_state = Arc::clone(&state);
        tokio::spawn(async move {
            let _ = run_admin(admin_state, addr).await;
        });
    }
    {
        // RocketMQ expires brokers that stop re-registering (brokerExpiredTime,
        // 2 min by default); the sweep also persists the pruned table.
        let prune_state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                let removed = prune_state.routes.prune_stale(prune_state.broker_ttl_ms);
                if removed > 0 {
                    tracing::info!(removed, "pruned stale brokers");
                    persist_routes(&prune_state);
                }
            }
        });
    }
    tracing::info!(listen = %state.listen, "mq-namesrv listening");
    loop {
        let (stream, peer) = listener.accept().await?;
        let state = Arc::clone(&state);
        let tls = tls_acceptor.clone();
        tokio::spawn(async move {
            let result = if let Some(acceptor) = tls {
                match acceptor.accept(stream).await {
                    Ok(stream) => handle_connection(stream, state).await,
                    Err(err) => {
                        tracing::warn!(%peer, error = %err, "namesrv tls handshake failed");
                        return;
                    }
                }
            } else {
                handle_connection(stream, state).await
            };
            if let Err(err) = result {
                tracing::warn!(%peer, error = %err, "namesrv connection closed");
            }
        });
    }
}

fn build_tls_acceptor(
    config: &NameServerConfig,
) -> std::io::Result<Option<tokio_rustls::TlsAcceptor>> {
    let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) else {
        return Ok(None);
    };
    let mut cert_reader = std::io::BufReader::new(std::fs::File::open(cert)?);
    let certs = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut key_reader = std::io::BufReader::new(std::fs::File::open(key)?);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "missing private key")
        })?;
    let builder = tokio_rustls::rustls::ServerConfig::builder();
    let builder = if let Some(ca) = &config.tls_client_ca {
        let mut ca_reader = std::io::BufReader::new(std::fs::File::open(ca)?);
        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca_reader) {
            roots
                .add(cert.map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        }
        let verifier = tokio_rustls::rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let server = builder
        .with_single_cert(certs, key)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(Some(tokio_rustls::TlsAcceptor::from(Arc::new(server))))
}

async fn notify_fence(target: &str, route: &str, epoch: u64, token: Option<&str>) {
    let Ok(mut stream) = TcpStream::connect(target).await else {
        return;
    };
    let body = format!("{{\"broker_addr\":\"{route}\",\"epoch\":{epoch}}}");
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "POST /fence HTTP/1.1\r\nHost: {target}\r\nContent-Type: application/json\r\n{auth}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(req.as_bytes()).await;
    let mut buf = [0u8; 256];
    let _ = stream.read(&mut buf).await;
}

async fn run_admin(state: Arc<NameServerConfig>, addr: SocketAddr) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "mq-namesrv admin listening");
    loop {
        let (mut stream, _) = listener.accept().await?;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let Ok(n) = stream.read(&mut buf).await else {
                return;
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let mut parts = req.lines().next().unwrap_or_default().split_whitespace();
            let method = parts.next().unwrap_or("GET");
            let path = parts.next().unwrap_or("/");
            let authorized = state.admin_token.as_ref().is_none_or(|token| {
                let expected = format!("authorization: Bearer {token}");
                req.lines().any(|line| line.eq_ignore_ascii_case(&expected))
            });
            let (status, body) = if !authorized {
                (
                    "401 Unauthorized",
                    "{\"error\":\"invalid admin token\"}".to_string(),
                )
            } else if (path.starts_with("/controller/heartbeat")
                || path.starts_with("/controller/registerBroker"))
                && method == "POST"
            {
                let addr = path
                    .split_once('?')
                    .and_then(|(_, query)| {
                        query.split('&').find_map(|pair| pair.strip_prefix("addr="))
                    })
                    .unwrap_or("");
                let leader = path
                    .split_once('?')
                    .and_then(|(_, query)| {
                        query
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("leader="))
                    })
                    .is_some_and(|value| value == "true" || value == "1");
                if addr.is_empty() {
                    (
                        "400 Bad Request",
                        "{\"error\":\"addr required\"}".to_string(),
                    )
                } else {
                    let mut controller =
                        crate::controller::ControllerState::load(&state.controller_file);
                    let old_master = controller.master.clone();
                    let old_epoch = controller.epoch;
                    let old_sync = controller.sync_state_set.clone();
                    let old_leaders = controller.leaders.clone();
                    controller.heartbeat_with_leader(addr, mq_common::now_ms(), leader);
                    let elected = controller.elect(mq_common::now_ms(), state.controller_ttl_ms);
                    let changed = controller.master != old_master
                        || controller.epoch != old_epoch
                        || controller.sync_state_set != old_sync
                        || controller.leaders != old_leaders;
                    if changed {
                        let _ = controller.save(&state.controller_file);
                    }
                    (
                        "200 OK",
                        serde_json::json!({
                            "addr": addr,
                            "alive": controller.alive(mq_common::now_ms(), state.controller_ttl_ms),
                            "master": controller.master,
                            "elected": elected,
                            "fenced": controller.fenced,
                            "epoch": controller.epoch,
                            "syncStateSet": controller.sync_state_set,
                            "leaders": controller.leaders,
                        })
                        .to_string(),
                    )
                }
            } else if path.starts_with("/controller/elect") && method == "POST" {
                let mut controller =
                    crate::controller::ControllerState::load(&state.controller_file);
                match controller.elect(mq_common::now_ms(), state.controller_ttl_ms) {
                    Some(addr) => {
                        let _ = controller.save(&state.controller_file);
                        (
                            "200 OK",
                            serde_json::json!({
                                "epoch": controller.epoch,
                                "master": controller.master,
                                "sync_state_set": controller.sync_state_set,
                                "addr": addr,
                            })
                            .to_string(),
                        )
                    }
                    None => (
                        "409 Conflict",
                        "{\"error\":\"no alive broker\"}".to_string(),
                    ),
                }
            } else if path == "/controller/getNextBrokerId" && method == "POST" {
                let controller = crate::controller::ControllerState::load(&state.controller_file);
                (
                    "200 OK",
                    serde_json::json!({ "brokerId": controller.next_broker_id() }).to_string(),
                )
            } else if path.starts_with("/controller/applyBrokerId") && method == "POST" {
                let query = path.split_once('?').map(|(_, q)| q).unwrap_or("");
                let mut broker_id = None;
                let mut addr = None;
                let mut register_code = String::new();
                for pair in query.split('&') {
                    let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                    match key {
                        "brokerId" => broker_id = value.parse::<u64>().ok(),
                        "addr" => addr = Some(value.to_string()),
                        "registerCode" => register_code = value.to_string(),
                        _ => {}
                    }
                }
                match (broker_id, addr) {
                    (Some(broker_id), Some(addr)) if !addr.is_empty() => {
                        let mut controller =
                            crate::controller::ControllerState::load(&state.controller_file);
                        match controller.apply_broker_id_with_code(broker_id, &addr, &register_code)
                        {
                            Ok(()) => {
                                let _ = controller.save(&state.controller_file);
                                (
                                    "200 OK",
                                    serde_json::json!({
                                        "brokerId": broker_id,
                                        "addr": addr,
                                        "nextBrokerId": controller.next_broker_id(),
                                    })
                                    .to_string(),
                                )
                            }
                            Err(err) => (
                                "409 Conflict",
                                serde_json::json!({ "error": err }).to_string(),
                            ),
                        }
                    }
                    _ => (
                        "400 Bad Request",
                        "{\"error\":\"brokerId and addr required\"}".to_string(),
                    ),
                }
            } else if path == "/controller/getSyncStateSet" {
                let controller = crate::controller::ControllerState::load(&state.controller_file);
                (
                    "200 OK",
                    serde_json::json!({
                        "epoch": controller.epoch,
                        "master": controller.master,
                        "syncStateSet": controller.sync_state_set,
                        "quorum": controller.quorum(),
                    })
                    .to_string(),
                )
            } else if path.starts_with("/controller/fence") && method == "POST" {
                let fenced = path
                    .split_once('?')
                    .and_then(|(_, query)| {
                        query
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("fenced="))
                    })
                    .map(|value| value == "true" || value == "1")
                    .unwrap_or(true);
                let mut controller =
                    crate::controller::ControllerState::load(&state.controller_file);
                controller.fenced = fenced;
                let _ = controller.save(&state.controller_file);
                (
                    "200 OK",
                    serde_json::json!({ "fenced": controller.fenced }).to_string(),
                )
            } else if path == "/controller/status" {
                let controller = crate::controller::ControllerState::load(&state.controller_file);
                (
                    "200 OK",
                    serde_json::json!({
                        "epoch": controller.epoch,
                        "master": controller.master,
                        "sync_state_set": controller.sync_state_set,
                        "alive": controller.alive(mq_common::now_ms(), state.controller_ttl_ms),
                        "quorum": controller.quorum(),
                        "fenced": controller.fenced,
                    })
                    .to_string(),
                )
            } else if method == "POST" {
                if let Some(addr) = path.strip_prefix("/broker/") {
                    let changed = {
                        let mut current = state.broker_addr.write().unwrap();
                        if current.as_str() == addr {
                            false
                        } else {
                            *current = addr.to_string();
                            true
                        }
                    };
                    let epoch = {
                        let mut epoch = state.broker_epoch.write().unwrap();
                        if changed {
                            *epoch += 1;
                        }
                        *epoch
                    };
                    for target in state.fence_notify.iter() {
                        let _ =
                            notify_fence(target, addr, epoch, state.fence_token.as_deref()).await;
                    }
                    if let Some(path) = &state.route_file {
                        let payload = serde_json::json!({
                            "broker_addr": addr,
                            "epoch": epoch,
                        });
                        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
                        if let Ok(mut file) = std::fs::File::create(&tmp) {
                            let _ = std::io::Write::write_all(
                                &mut file,
                                payload.to_string().as_bytes(),
                            );
                            let _ = file.sync_all();
                            let _ = std::fs::rename(&tmp, path);
                        }
                    }
                    (
                        "200 OK",
                        format!("{{\"broker_addr\":\"{addr}\",\"epoch\":{epoch}}}"),
                    )
                } else {
                    ("404 Not Found", "{\"error\":\"not found\"}".to_string())
                }
            } else {
                (
                    "200 OK",
                    format!(
                        "{{\"broker_addr\":\"{}\",\"epoch\":{}}}",
                        state.broker_addr.read().unwrap(),
                        state.broker_epoch.read().unwrap()
                    ),
                )
            };
            let resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        });
    }
}

async fn handle_connection<S>(mut stream: S, state: Arc<NameServerConfig>) -> std::io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut buf = BytesMut::with_capacity(8192);
    loop {
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
        loop {
            let frame = decode_frame(&mut buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            let Some(frame) = frame else { break };
            let serialize_type = frame.serialize_type;
            let cmd = RemotingCommand::decode(frame)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            let oneway = cmd.is_oneway();
            let resp = handle_command(cmd, &state)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            if !oneway {
                if let Some(mut resp) = resp {
                    resp.serialize_type = serialize_type;
                    let encoded = resp.encode().map_err(to_io)?;
                    stream.write_all(&encoded).await?;
                }
            }
        }
    }
}

fn to_io(e: mq_common::MqError) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
}

/// Topics carried by a `REGISTER_BROKER` body.
///
/// RocketMQ sends `RegisterBrokerBody {topicConfigTable, filterServerList}`;
/// this also accepts a bare string array so tests (and future brokers) can send
/// the short form.
fn registration_topic_configs(body: &[u8]) -> Vec<(String, Option<i32>)> {
    if body.is_empty() {
        return Vec::new();
    }
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Vec::new();
    };
    if let Some(table) = value.get("topicConfigTable").and_then(|v| v.as_object()) {
        return table
            .iter()
            .map(|(topic, config)| {
                let nums = config
                    .get("writeQueueNums")
                    .or_else(|| config.get("readQueueNums"))
                    .and_then(|value| value.as_i64())
                    .map(|value| value as i32)
                    .filter(|value| *value > 0);
                (topic.clone(), nums)
            })
            .collect();
    }
    if let Some(list) = value.as_array() {
        return list
            .iter()
            .filter_map(|entry| entry.as_str().map(|topic| (topic.to_string(), None)))
            .collect();
    }
    Vec::new()
}

/// Persist the registry (and the legacy broker_addr/epoch fields the native
/// admin tooling reads) to `--route-file`, atomically.
fn persist_routes(state: &NameServerConfig) {
    let Some(path) = &state.route_file else {
        return;
    };
    let mut value: serde_json::Value = std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    let brokers: Vec<serde_json::Value> = state
        .routes
        .list()
        .into_iter()
        .map(|route| {
            serde_json::json!({
                "cluster": route.cluster,
                "brokerName": route.broker_name,
                "brokerId": route.broker_id,
                "addr": route.addr,
                "topics": route.topics,
                "lastSeenMs": route.last_seen_ms,
            })
        })
        .collect();
    value["brokers"] = serde_json::Value::Array(brokers);
    value["broker_addr"] = serde_json::Value::String(state.broker_addr.read().unwrap().clone());
    value["epoch"] = serde_json::Value::Number((*state.broker_epoch.read().unwrap()).into());
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    match serde_json::to_vec_pretty(&value) {
        Ok(bytes) => {
            if let Err(err) = std::fs::write(&tmp, bytes) {
                tracing::warn!(path = %tmp.display(), error = %err, "failed to write route file");
            } else if let Err(err) = std::fs::rename(&tmp, path) {
                tracing::warn!(path = %path.display(), error = %err, "failed to replace route file");
            }
        }
        Err(err) => tracing::warn!(error = %err, "failed to encode route file"),
    }
}

/// Build `TopicRouteData` from the live registry, falling back to the static
/// single-broker route when no broker has registered.
///
/// When brokers report topic lists, only owners of `topic` are returned. If no
/// broker owns it (a topic the client is about to auto-create) the full registry
/// is returned, matching the permissive `TBW102` behaviour of 4.9.x.
fn route_for(state: &NameServerConfig, topic: &str) -> TopicRouteData {
    if let Some(route) = state.routes.topic_route(topic) {
        return route;
    }
    let routes = state.routes.list();
    if routes.is_empty() {
        return TopicRouteData::single_broker(
            state.cluster.clone(),
            state.broker_name.clone(),
            state.broker_addr.read().unwrap().clone(),
            state.queues,
        );
    }
    let selected: Vec<BrokerRoute> = if state.routes.has_topic_reports() {
        let owners = state.routes.brokers_for_topic(topic);
        if owners.is_empty() {
            routes
        } else {
            owners
        }
    } else {
        routes
    };
    let topic_queue_nums = selected
        .iter()
        .filter_map(|route| route.topic_queue_nums.get(topic).copied())
        .max()
        .or_else(|| {
            selected
                .iter()
                .filter_map(|route| route.default_queue_nums)
                .max()
        })
        .unwrap_or(state.queues);
    let mut groups: BTreeMap<(String, String), BTreeMap<u64, String>> = BTreeMap::new();
    for route in selected {
        groups
            .entry((route.cluster, route.broker_name))
            .or_default()
            .insert(route.broker_id, route.addr);
    }
    let mut queue_datas = Vec::with_capacity(groups.len());
    let mut broker_datas = Vec::with_capacity(groups.len());
    for ((cluster, broker_name), addrs) in groups {
        queue_datas.push(QueueData {
            broker_name: broker_name.clone(),
            read_queue_nums: topic_queue_nums,
            write_queue_nums: topic_queue_nums,
            perm: 6,
            topic_sys_flag: 0,
        });
        let mut broker_addrs = BTreeMap::new();
        for (id, addr) in addrs {
            broker_addrs.insert(id.to_string(), addr);
        }
        broker_datas.push(BrokerData {
            cluster,
            broker_name,
            broker_addrs,
        });
    }
    TopicRouteData {
        order_topic_conf: None,
        queue_datas,
        broker_datas,
        filter_server_table: BTreeMap::new(),
    }
}

/// `GET_BROKER_CLUSTER_INFO` body: broker/cluster address tables.
fn cluster_info(state: &NameServerConfig) -> serde_json::Value {
    let groups = state.routes.groups();
    let mut broker_addr_table = serde_json::Map::new();
    let mut cluster_addr_table: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if groups.is_empty() {
        broker_addr_table.insert(
            state.broker_name.clone(),
            serde_json::json!({
                "cluster": state.cluster,
                "brokerName": state.broker_name,
                "brokerAddrs": { "0": state.broker_addr.read().unwrap().clone() },
            }),
        );
        cluster_addr_table
            .entry(state.cluster.clone())
            .or_default()
            .push(state.broker_name.clone());
    } else {
        for ((cluster, broker_name), addrs) in groups {
            let mut addr_map = serde_json::Map::new();
            for (id, addr) in addrs {
                addr_map.insert(id.to_string(), serde_json::Value::String(addr));
            }
            broker_addr_table.insert(
                broker_name.clone(),
                serde_json::json!({
                    "cluster": cluster,
                    "brokerName": broker_name,
                    "brokerAddrs": addr_map,
                }),
            );
            cluster_addr_table
                .entry(cluster)
                .or_default()
                .push(broker_name);
        }
    }
    serde_json::json!({
        "brokerAddrTable": broker_addr_table,
        "clusterAddrTable": cluster_addr_table,
    })
}

fn handle_command(
    cmd: RemotingCommand,
    state: &NameServerConfig,
) -> MqResult<Option<RemotingCommand>> {
    let opaque = cmd.opaque;
    let ext = cmd.ext_fields.as_ref();
    let mut resp = RemotingCommand::response(response_code::SUCCESS, opaque);
    match cmd.code {
        request_code::GET_ROUTEINFO_BY_TOPIC => {
            let topic = ext
                .and_then(|m| m.get("topic"))
                .ok_or_else(|| mq_common::MqError::Protocol("missing topic".into()))?;
            let route = route_for(state, topic);
            state.topics.write().unwrap().insert(topic.to_string());
            tracing::info!(topic, brokers = state.routes.len(), "route lookup");
            resp = resp.with_body(route.to_json()?);
        }
        request_code::GET_ALL_TOPIC_LIST_FROM_NAMESERVER => {
            let topics: Vec<String> = state.topics.read().unwrap().iter().cloned().collect();
            let body = serde_json::json!({
                "topicList": topics,
                "brokerAddr": state.broker_addr.read().unwrap().clone(),
            })
            .to_string();
            resp = resp.with_body(body);
        }
        request_code::GET_SYSTEM_TOPIC_LIST_FROM_NS => {
            let body = serde_json::json!({
                "topicList": [
                    "TBW102",
                    "%RETRY%full_link_consumer",
                    "RMQ_SYS_TRACE_TOPIC",
                    "RMQ_SYS_TRANS_HALF_TOPIC",
                    "RMQ_SYS_TRANS_OP_HALF_TOPIC"
                ]
            });
            resp = resp.with_body(body.to_string());
        }
        request_code::GET_TOPICS_BY_CLUSTER => {
            let cluster = ext
                .and_then(|m| m.get("cluster"))
                .map(String::as_str)
                .unwrap_or("")
                .to_string();
            if cluster.is_empty() {
                resp = RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                    .with_remark("cluster is required");
            } else {
                let topics: Vec<String> = if cluster == state.cluster {
                    state.topics.read().unwrap().iter().cloned().collect()
                } else {
                    Vec::new()
                };
                resp = resp.with_body(
                    serde_json::json!({ "topicList": topics, "cluster": cluster }).to_string(),
                );
            }
        }
        request_code::GET_NAMESRV_CONFIG => {
            let overrides = state.overrides.read().unwrap();
            let mut config = serde_json::Map::new();
            config.insert(
                "listenAddr".into(),
                serde_json::json!(state.listen.to_string()),
            );
            config.insert("clusterName".into(), serde_json::json!(state.cluster));
            config.insert("brokerName".into(), serde_json::json!(state.broker_name));
            config.insert("queues".into(), serde_json::json!(state.queues));
            config.insert("brokerTtlMs".into(), serde_json::json!(state.broker_ttl_ms));
            config.insert(
                "brokerEpoch".into(),
                serde_json::json!(*state.broker_epoch.read().unwrap()),
            );
            for (key, value) in overrides.iter() {
                config.insert(key.clone(), serde_json::json!(value));
            }
            let body = serde_json::json!({ "config": config });
            resp = resp.with_body(serde_json::to_vec(&body).unwrap_or_default());
        }
        request_code::UPDATE_NAMESRV_CONFIG => {
            let parsed: serde_json::Value = serde_json::from_slice(&cmd.body).unwrap_or_default();
            let entries = parsed
                .get("config")
                .and_then(|v| v.as_object())
                .cloned()
                .or_else(|| parsed.as_object().cloned())
                .unwrap_or_default();
            let mut overrides = state.overrides.write().unwrap();
            for (key, value) in entries {
                let text = match value {
                    serde_json::Value::String(text) => text,
                    other => other.to_string(),
                };
                overrides.insert(key, text);
            }
            if let Some(path) = overrides_path(state) {
                if let Ok(bytes) = serde_json::to_vec(&*overrides) {
                    let _ = std::fs::write(path, bytes);
                }
            }
            resp = resp.with_remark(format!(
                "updated {} namesrv config entries",
                overrides.len()
            ));
        }
        request_code::QUERY_DATA_VERSION => {
            // The nameserver keeps a monotonic epoch that advances on every
            // broker registration; expose it as the topic-config data version.
            let counter = *state.broker_epoch.read().unwrap();
            resp = resp.with_body(
                serde_json::json!({
                    "counter": counter,
                    "timestamp": mq_common::now_ms(),
                })
                .to_string(),
            );
            resp.put_ext("changed", "true");
        }
        request_code::GET_BROKER_CLUSTER_INFO => {
            resp = resp.with_body(cluster_info(state).to_string());
        }
        request_code::REGISTER_BROKER => {
            // RocketMQ `RegisterBrokerRequestHeader`: clusterName, brokerAddr,
            // brokerName, brokerId (+ haServerAddr). The same request is the
            // broker's periodic heartbeat.
            let cluster = ext
                .and_then(|m| m.get("clusterName"))
                .unwrap_or(&state.cluster)
                .to_string();
            let broker_name = ext
                .and_then(|m| m.get("brokerName"))
                .unwrap_or(&state.broker_name)
                .to_string();
            let broker_id = ext
                .and_then(|m| m.get("brokerId"))
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            match ext.and_then(|m| m.get("brokerAddr")) {
                Some(addr) if !addr.is_empty() => {
                    let registry_was_empty = state.routes.is_empty();
                    state.routes.register(BrokerRoute {
                        cluster: cluster.clone(),
                        broker_name: broker_name.clone(),
                        broker_id,
                        addr: addr.to_string(),
                        topics: Vec::new(),
                        topic_queue_nums: std::collections::HashMap::new(),
                        default_queue_nums: ext
                            .and_then(|m| m.get("defaultTopicQueueNums"))
                            .and_then(|value| value.parse::<i32>().ok()),
                        last_seen_ms: mq_common::now_ms(),
                    })?;
                    let configs = registration_topic_configs(&cmd.body);
                    let topics: Vec<String> =
                        configs.iter().map(|(topic, _)| topic.clone()).collect();
                    if !topics.is_empty() {
                        let mut queue_nums = std::collections::HashMap::new();
                        for (topic, nums) in &configs {
                            if let Some(nums) = nums {
                                queue_nums.insert(topic.clone(), *nums);
                            }
                        }
                        state.routes.set_topics_with_queue_nums(
                            &cluster,
                            &broker_name,
                            broker_id,
                            topics.clone(),
                            queue_nums,
                        );
                        // 4.9.8 keeps a global topic list for 206; a registration
                        // carrying topicConfigTable must extend it immediately.
                        {
                            let mut known = state.topics.write().unwrap();
                            for topic in &topics {
                                known.insert(topic.clone());
                            }
                        }
                    }
                    // The static address backs the admin/fence endpoints. Let the
                    // first registered master (or this namesrv's configured
                    // broker) claim it; later masters must not hijack it.
                    if broker_id == 0 && (registry_was_empty || broker_name == state.broker_name) {
                        *state.broker_addr.write().unwrap() = addr.to_string();
                    }
                    tracing::info!(%cluster, %broker_name, broker_id, addr, "broker registered");
                    persist_routes(state);
                }
                _ => {
                    resp = RemotingCommand::response(response_code::SYSTEM_ERROR, opaque)
                        .with_remark("missing brokerAddr in REGISTER_BROKER");
                }
            }
        }
        request_code::UNREGISTER_BROKER => {
            let cluster = ext
                .and_then(|m| m.get("clusterName"))
                .unwrap_or(&state.cluster)
                .to_string();
            let broker_name = ext
                .and_then(|m| m.get("brokerName"))
                .unwrap_or(&state.broker_name)
                .to_string();
            let broker_id = ext
                .and_then(|m| m.get("brokerId"))
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            state.routes.unregister(&cluster, &broker_name, broker_id);
            tracing::info!(%cluster, %broker_name, broker_id, "broker unregistered");
            persist_routes(state);
        }
        request_code::HEART_BEAT => {
            // Broker heartbeats may carry broker identity; client heartbeats do
            // not and are simply acknowledged.
            if let (Some(name), Some(id)) = (
                ext.and_then(|m| m.get("brokerName")),
                ext.and_then(|m| m.get("brokerId"))
                    .and_then(|value| value.parse::<u64>().ok()),
            ) {
                let cluster = ext
                    .and_then(|m| m.get("clusterName"))
                    .unwrap_or(&state.cluster)
                    .to_string();
                state.routes.heartbeat(&cluster, name, id);
            }
        }
        216 => {
            // DELETE_TOPIC_IN_NAMESRV: drop the static topic route.
            if let Some(topic) = ext.and_then(|m| m.get("topic")) {
                state.topics.write().unwrap().remove(topic);
                state.routes.remove_topic_route(topic);
            }
        }
        request_code::REGISTER_TOPIC_IN_NAMESRV => {
            let topic = ext
                .and_then(|m| m.get("topic"))
                .ok_or_else(|| mq_common::MqError::Protocol("missing topic".into()))?;
            let route: mq_protocol::route::TopicRouteData = serde_json::from_slice(&cmd.body)
                .map_err(|error| {
                    mq_common::MqError::Protocol(format!("register topic body: {error}"))
                })?;
            state.routes.set_topic_route(topic, route);
            state.topics.write().unwrap().insert(topic.to_string());
        }
        _ => {
            resp = RemotingCommand::response(response_code::REQUEST_CODE_NOT_SUPPORTED, opaque)
                .with_remark(format!("unsupported request code {}", cmd.code));
        }
    }
    Ok(Some(resp))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> NameServerConfig {
        NameServerConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            cluster: "DefaultCluster".into(),
            broker_name: "broker-a".into(),
            broker_addr: Arc::new(RwLock::new("127.0.0.1:10921".into())),
            queues: 8,
            topics: Arc::new(RwLock::new(HashSet::new())),
            routes: Arc::new(RouteTable::default()),
            admin_listen: None,
            broker_epoch: Arc::new(RwLock::new(1)),
            fence_notify: Arc::new(Vec::new()),
            fence_token: None,
            admin_token: None,
            route_file: None,
            broker_ttl_ms: 120_000,
            controller_file: std::env::temp_dir().join("mq-namesrv-controller-test.json"),
            controller_ttl_ms: 10_000,
            tls_cert: None,
            tls_key: None,
            tls_client_ca: None,
            overrides: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    #[test]
    fn route_lookup_returns_body() {
        let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, 1);
        cmd.put_ext("topic", "orders");
        let resp = handle_command(cmd, &config()).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        assert!(!resp.body.is_empty());
        let route: TopicRouteData = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(route.queue_datas[0].read_queue_nums, 8);
    }

    #[test]
    fn topics_by_cluster_filters_by_cluster() {
        let cfg = config();
        cfg.topics.write().unwrap().insert("orders".into());
        let mut cmd = RemotingCommand::request(request_code::GET_TOPICS_BY_CLUSTER, 1);
        cmd.put_ext("cluster", "DefaultCluster");
        let resp = handle_command(cmd, &cfg).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        let topics: Vec<String> = body["topicList"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert!(topics.contains(&"orders".to_string()), "topics: {topics:?}");

        let mut other = RemotingCommand::request(request_code::GET_TOPICS_BY_CLUSTER, 2);
        other.put_ext("cluster", "OtherCluster");
        let resp = handle_command(other, &cfg).unwrap().unwrap();
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["topicList"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn register_topic_in_namesrv_overrides_route() {
        use mq_protocol::route::TopicRouteData;
        let state = config();
        let mut route = TopicRouteData::single_broker(
            "DefaultCluster".to_string(),
            "broker-a".to_string(),
            "127.0.0.1:10921".to_string(),
            4,
        );
        route.queue_datas[0].read_queue_nums = 3;
        route.queue_datas[0].write_queue_nums = 3;
        let mut register = RemotingCommand::request(request_code::REGISTER_TOPIC_IN_NAMESRV, 1);
        register.put_ext("topic", "static-topic");
        register.body = route.to_json().unwrap().into();
        let response = handle_command(register, &state).unwrap().unwrap();
        assert_eq!(response.code, response_code::SUCCESS);

        let mut get = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, 2);
        get.put_ext("topic", "static-topic");
        let response = handle_command(get, &state).unwrap().unwrap();
        let route: TopicRouteData = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(route.queue_datas[0].read_queue_nums, 3);
    }

    #[test]
    fn query_data_version_reports_epoch() {
        let cfg = config();
        *cfg.broker_epoch.write().unwrap() = 7;
        let resp = handle_command(
            RemotingCommand::request(request_code::QUERY_DATA_VERSION, 1),
            &cfg,
        )
        .unwrap()
        .unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["counter"].as_u64(), Some(7));
        assert!(body["timestamp"].as_i64().unwrap_or(0) > 0);
        assert_eq!(
            resp.ext_fields
                .as_ref()
                .and_then(|f| f.get("changed"))
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn system_topic_list_returns_topic_list() {
        let cmd = RemotingCommand::request(request_code::GET_SYSTEM_TOPIC_LIST_FROM_NS, 1);
        let resp = handle_command(cmd, &config()).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert!(body["topicList"].as_array().is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn heartbeat_response_includes_epoch_and_sync_set() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let admin_port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut cfg = config();
        cfg.controller_file = std::env::temp_dir().join(format!(
            "mq-namesrv-heartbeat-{}-{}.json",
            std::process::id(),
            mq_common::now_ms()
        ));
        cfg.admin_listen = Some(format!("127.0.0.1:{admin_port}").parse().unwrap());
        let admin_addr: std::net::SocketAddr = format!("127.0.0.1:{admin_port}").parse().unwrap();
        let state = Arc::new(cfg);
        tokio::spawn(run_admin(state, admin_addr));
        for _ in 0..50 {
            if std::net::TcpStream::connect(("127.0.0.1", admin_port)).is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", admin_port)).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        write!(
            stream,
            "POST /controller/heartbeat?addr=127.0.0.1:10921&leader=true HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = [0u8; 2048];
        let n = stream.read(&mut response).unwrap();
        let response = String::from_utf8_lossy(&response[..n]);
        assert!(response.contains("\"epoch\":"));
        assert!(response.contains("\"syncStateSet\":"));
        assert!(response.contains("\"leaders\":"));
    }

    fn register_cmd(name: &str, id: u64, addr: &str) -> RemotingCommand {
        let mut cmd = RemotingCommand::request(request_code::REGISTER_BROKER, 1);
        cmd.put_ext("clusterName", "DefaultCluster");
        cmd.put_ext("brokerName", name);
        cmd.put_ext("brokerId", id.to_string());
        cmd.put_ext("brokerAddr", addr);
        cmd
    }

    #[test]
    fn register_broker_with_topics_updates_topic_list() {
        let state = config();
        let mut cmd = register_cmd("broker-a", 0, "127.0.0.1:10911");
        cmd.body = bytes::Bytes::from(
            serde_json::json!({
                "topicConfigTable": {
                    "MatrixTopic": {
                        "topicName": "MatrixTopic",
                        "readQueueNums": 4,
                        "writeQueueNums": 4,
                        "perm": 6
                    }
                },
                "filterServerList": []
            })
            .to_string(),
        );
        let resp = handle_command(cmd, &state).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);

        let list = RemotingCommand::request(request_code::GET_ALL_TOPIC_LIST_FROM_NAMESERVER, 2);
        let resp = handle_command(list, &state).unwrap().unwrap();
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        let topics = body["topicList"].as_array().unwrap();
        assert!(
            topics.iter().any(|topic| topic == "MatrixTopic"),
            "topics: {topics:?}"
        );
    }

    #[test]
    fn register_broker_builds_multi_broker_route() {
        let state = config();
        for (name, id, addr) in [
            ("broker-a", 0u64, "127.0.0.1:10911"),
            ("broker-a", 1, "127.0.0.1:10912"),
            ("broker-b", 0, "127.0.0.1:10921"),
        ] {
            let resp = handle_command(register_cmd(name, id, addr), &state)
                .unwrap()
                .unwrap();
            assert_eq!(resp.code, response_code::SUCCESS);
        }
        assert_eq!(state.routes.len(), 3);
        // The master address also updates the static fallback used by the
        // admin endpoints.
        assert_eq!(&*state.broker_addr.read().unwrap(), "127.0.0.1:10911");

        let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, 2);
        cmd.put_ext("topic", "orders");
        let resp = handle_command(cmd, &state).unwrap().unwrap();
        let route: TopicRouteData = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(route.broker_datas.len(), 2);
        assert_eq!(route.queue_datas.len(), 2);
        let a = route
            .broker_datas
            .iter()
            .find(|b| b.broker_name == "broker-a")
            .unwrap();
        assert_eq!(a.broker_addrs.len(), 2);
        assert_eq!(a.broker_addrs["0"], "127.0.0.1:10911");
        assert_eq!(a.broker_addrs["1"], "127.0.0.1:10912");
        assert!(route
            .broker_datas
            .iter()
            .any(|b| b.broker_name == "broker-b"));
    }

    #[test]
    fn unregister_broker_removes_it_from_route() {
        let state = config();
        for (name, id, addr) in [
            ("broker-a", 0u64, "127.0.0.1:10911"),
            ("broker-a", 1, "127.0.0.1:10912"),
        ] {
            handle_command(register_cmd(name, id, addr), &state).unwrap();
        }
        let mut cmd = RemotingCommand::request(request_code::UNREGISTER_BROKER, 3);
        cmd.put_ext("clusterName", "DefaultCluster");
        cmd.put_ext("brokerName", "broker-a");
        cmd.put_ext("brokerId", "1");
        let resp = handle_command(cmd, &state).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        assert_eq!(state.routes.len(), 1);
        let route = route_for(&state, "orders");
        assert_eq!(route.broker_datas.len(), 1);
        assert_eq!(route.broker_datas[0].broker_addrs.len(), 1);
    }

    #[test]
    fn register_without_address_is_rejected() {
        let state = config();
        let mut cmd = RemotingCommand::request(request_code::REGISTER_BROKER, 4);
        cmd.put_ext("brokerName", "broker-x");
        cmd.put_ext("brokerId", "0");
        let resp = handle_command(cmd, &state).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SYSTEM_ERROR);
        assert!(state.routes.is_empty());
    }

    #[test]
    fn empty_registry_falls_back_to_static_route() {
        let state = config();
        let route = route_for(&state, "orders");
        assert_eq!(route.broker_datas.len(), 1);
        assert_eq!(route.broker_datas[0].broker_name, "broker-a");
        assert_eq!(route.broker_datas[0].broker_addrs["0"], "127.0.0.1:10921");
    }

    #[test]
    fn route_filters_by_reported_topics() {
        let state = config();
        for (broker, addr, topic) in [
            ("broker-a", "127.0.0.1:10911", "orders"),
            ("broker-b", "127.0.0.1:10921", "payments"),
        ] {
            let mut cmd = register_cmd(broker, 0, addr);
            cmd.body = bytes::Bytes::from(
                serde_json::json!({ "topicConfigTable": { topic: {} } }).to_string(),
            );
            handle_command(cmd, &state).unwrap();
        }
        let orders = route_for(&state, "orders");
        assert_eq!(orders.broker_datas.len(), 1);
        assert_eq!(orders.broker_datas[0].broker_name, "broker-a");
        let payments = route_for(&state, "payments");
        assert_eq!(payments.broker_datas.len(), 1);
        assert_eq!(payments.broker_datas[0].broker_name, "broker-b");
        // A topic nobody reported yet (auto-create) falls back to the full
        // registry, matching TBW102 behaviour.
        let unknown = route_for(&state, "brand-new-topic");
        assert_eq!(unknown.broker_datas.len(), 2);
    }

    #[test]
    fn heartbeat_refreshes_registered_broker() {
        let state = config();
        handle_command(register_cmd("broker-a", 0, "127.0.0.1:10911"), &state).unwrap();
        let mut cmd = RemotingCommand::request(request_code::HEART_BEAT, 5);
        cmd.put_ext("clusterName", "DefaultCluster");
        cmd.put_ext("brokerName", "broker-a");
        cmd.put_ext("brokerId", "0");
        let resp = handle_command(cmd, &state).unwrap().unwrap();
        assert_eq!(resp.code, response_code::SUCCESS);
        assert_eq!(state.routes.len(), 1);
    }
}
