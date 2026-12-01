//! Minimal RocketMQ-compatible NameServer for R1.
//!
//! It serves a single static broker route so a Java 4.9.8 producer/consumer can
//! resolve a topic and connect to `mq-broker`. Dynamic broker registration and
//! multi-node route merging come in R2.

use bytes::BytesMut;
use mq_common::Result as MqResult;
use mq_protocol::request_code;
use mq_protocol::response_code;
use mq_protocol::route::TopicRouteData;
use mq_protocol::{decode_frame, RemotingCommand};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Debug)]
pub struct NameServerConfig {
    pub listen: SocketAddr,
    pub cluster: String,
    pub broker_name: String,
    pub broker_addr: Arc<RwLock<String>>,
    pub queues: i32,
    pub topics: Arc<RwLock<HashSet<String>>>,
    pub admin_listen: Option<SocketAddr>,
    pub broker_epoch: Arc<RwLock<u64>>,
    pub fence_notify: Arc<Vec<String>>,
    pub fence_token: Option<String>,
    pub admin_token: Option<String>,
    pub route_file: Option<std::path::PathBuf>,
    pub controller_file: std::path::PathBuf,
    pub controller_ttl_ms: i64,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub tls_client_ca: Option<String>,
}

pub async fn run(config: NameServerConfig) -> std::io::Result<()> {
    let listener = TcpListener::bind(config.listen).await?;
    let tls_acceptor = build_tls_acceptor(&config)?;
    let state = Arc::new(config);
    if let Some(addr) = state.admin_listen {
        let admin_state = Arc::clone(&state);
        tokio::spawn(async move {
            let _ = run_admin(admin_state, addr).await;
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
            let route = TopicRouteData::single_broker(
                state.cluster.clone(),
                state.broker_name.clone(),
                state.broker_addr.read().unwrap().clone(),
                state.queues,
            );
            state.topics.write().unwrap().insert(topic.to_string());
            tracing::info!(topic, broker = %state.broker_addr.read().unwrap(), "route lookup");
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
        request_code::GET_BROKER_CLUSTER_INFO => {
            let body = serde_json::json!({
                "brokerAddrTable": {
                    &state.broker_name: {
                        "cluster": &state.cluster,
                        "brokerName": &state.broker_name,
                        "brokerAddrs": { "0": &*state.broker_addr.read().unwrap() }
                    }
                },
                "clusterAddrTable": {
                    &state.cluster: [&state.broker_name]
                }
            })
            .to_string();
            resp = resp.with_body(body);
        }
        request_code::HEART_BEAT
        | request_code::REGISTER_BROKER
        | request_code::UNREGISTER_BROKER => {
            // Static R1 route: accept heartbeats/registrations without mutating it.
            tracing::debug!(code = cmd.code, "namesrv control request");
        }
        216 => {
            // DELETE_TOPIC_IN_NAMESRV: drop the static topic route.
            if let Some(topic) = ext.and_then(|m| m.get("topic")) {
                state.topics.write().unwrap().remove(topic);
            }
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
            admin_listen: None,
            broker_epoch: Arc::new(RwLock::new(1)),
            fence_notify: Arc::new(Vec::new()),
            fence_token: None,
            admin_token: None,
            route_file: None,
            controller_file: std::env::temp_dir().join("mq-namesrv-controller-test.json"),
            controller_ttl_ms: 10_000,
            tls_cert: None,
            tls_key: None,
            tls_client_ca: None,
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
}
