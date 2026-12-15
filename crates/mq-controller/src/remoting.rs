//! Minimal Remoting transport for the 5.5.1 controller request codes.
//! 5.5.1 controller 请求码的最小 Remoting 传输。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};

use crate::service::ControllerService;

/// Serve controller Remoting requests forever.
/// 持续处理 controller Remoting 请求。
pub fn serve_remoting(
    listener: TcpListener,
    service: Arc<Mutex<ControllerService>>,
) -> std::io::Result<()> {
    serve_remoting_with_applier(listener, service, Arc::new(|_| {}))
}

/// Serve controller requests and call `applier` for every accepted APPEND.
/// 处理 controller 请求，并对每个接受的 APPEND 调用 `applier`。
pub fn serve_remoting_with_applier(
    listener: TcpListener,
    service: Arc<Mutex<ControllerService>>,
    applier: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
) -> std::io::Result<()> {
    for stream in listener.incoming() {
        let stream = stream?;
        let service = Arc::clone(&service);
        let applier = Arc::clone(&applier);
        std::thread::spawn(move || {
            let _ = handle_connection(stream, service, applier);
        });
    }
    Ok(())
}

fn handle_connection(
    mut stream: TcpStream,
    service: Arc<Mutex<ControllerService>>,
    applier: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
) -> std::io::Result<()> {
    let mut buffer = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        while let Some(frame) = decode_frame(&mut buffer)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?
        {
            let request = RemotingCommand::decode(frame)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
            let response = dispatch(request, &service, &applier);
            let bytes = response.encode().map_err(|err| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string())
            })?;
            stream.write_all(&bytes)?;
        }
    }
}

fn dispatch(
    request: RemotingCommand,
    service: &Arc<Mutex<ControllerService>>,
    applier: &Arc<dyn Fn(Vec<u8>) + Send + Sync>,
) -> RemotingCommand {
    let opaque = request.opaque;
    let ext = request.ext_fields.clone().unwrap_or_default();
    let cluster = ext
        .get("cluster")
        .cloned()
        .unwrap_or_else(|| "default".to_string());
    let broker = ext
        .get("brokerName")
        .or_else(|| ext.get("broker"))
        .cloned()
        .unwrap_or_default();
    let mut service = service.lock().unwrap();
    let (code, body) = match request.code {
        request_code::CONTROLLER_REGISTER_BROKER => {
            let body = serde_json::json!({"cluster": cluster, "broker": broker}).to_string();
            let (status, value) = service.handle("POST", "/register", &body);
            (
                if status == 200 {
                    response_code::SUCCESS
                } else {
                    response_code::SYSTEM_ERROR
                },
                value.to_string(),
            )
        }
        request_code::CONTROLLER_ELECT_MASTER => {
            let epoch = ext
                .get("epoch")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            let body = serde_json::json!({
                "cluster": cluster,
                "broker": broker,
                "epoch": epoch,
            })
            .to_string();
            let (status, value) = service.handle("POST", "/elect", &body);
            (
                if status == 200 {
                    response_code::SUCCESS
                } else {
                    response_code::SYSTEM_ERROR
                },
                value.to_string(),
            )
        }
        request_code::CONTROLLER_GET_REPLICA_INFO => {
            let state = service.state();
            (
                response_code::SUCCESS,
                serde_json::json!({
                    "leader": state.leader(),
                    "epoch": state.epoch(),
                    "online": state.online_replicas(),
                    "replicas": state.replica_count(),
                })
                .to_string(),
            )
        }
        request_code::CONTROLLER_ALTER_SYNC_STATE_SET => {
            let names: Vec<String> = ext
                .get("syncStateSet")
                .map(|value| {
                    value
                        .split(',')
                        .map(|name| name.trim().to_string())
                        .filter(|name| !name.is_empty())
                        .collect()
                })
                .unwrap_or_default();
            let mut service = service;
            let sync = service.state_mut().alter_sync_state_set(&cluster, &names);
            (
                response_code::SUCCESS,
                serde_json::json!({ "syncStateSet": sync, "epoch": service.state().epoch() })
                    .to_string(),
            )
        }
        request_code::NOTIFY_BROKER_ROLE_CHANGED => {
            if broker.is_empty() {
                (
                    response_code::SYSTEM_ERROR,
                    serde_json::json!({ "error": "brokerName is required" }).to_string(),
                )
            } else {
                let role = ext
                    .get("role")
                    .map(|value| value.as_str())
                    .unwrap_or("slave");
                let changed = service.set_role(&cluster, &broker, role == "master");
                (
                    response_code::SUCCESS,
                    serde_json::json!({ "changed": changed, "role": role }).to_string(),
                )
            }
        }
        request_code::UPDATE_CONTROLLER_CONFIG => {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).unwrap_or_else(|_| serde_json::json!({}));
            let updated = service.update_config(&body);
            (
                response_code::SUCCESS,
                serde_json::json!({ "updated": updated }).to_string(),
            )
        }
        request_code::GET_BROKER_EPOCH_CACHE => {
            let epochs: Vec<serde_json::Value> = service
                .state()
                .broker_epochs()
                .iter()
                .map(|(broker, epoch)| {
                    serde_json::json!({
                        "cluster": broker.cluster,
                        "brokerName": broker.broker_name,
                        "epoch": epoch,
                    })
                })
                .collect();
            (
                response_code::SUCCESS,
                serde_json::json!({ "epochCache": epochs }).to_string(),
            )
        }
        request_code::CONTROLLER_GET_SYNC_STATE_DATA => {
            let snapshot = service.state().snapshot();
            let sync_state_set: Vec<serde_json::Value> = snapshot
                .replicas
                .iter()
                .filter(|(_, state)| !matches!(state, crate::ReplicaState::Offline))
                .map(|(broker, state)| {
                    serde_json::json!({
                        "cluster": broker.cluster,
                        "brokerName": broker.broker_name,
                        "state": format!("{state:?}"),
                    })
                })
                .collect();
            (
                response_code::SUCCESS,
                serde_json::json!({
                    "leader": snapshot.leader.map(|broker| broker.broker_name),
                    "epoch": snapshot.epoch,
                    "syncStateSet": sync_state_set,
                })
                .to_string(),
            )
        }
        request_code::CONTROLLER_GET_NEXT_BROKER_ID => {
            let next = service.state().next_broker_id();
            (
                response_code::SUCCESS,
                serde_json::json!({ "nextBrokerId": next }).to_string(),
            )
        }
        request_code::CLEAN_BROKER_DATA => {
            if broker.is_empty() {
                (
                    response_code::SYSTEM_ERROR,
                    serde_json::json!({ "error": "brokerName is required" }).to_string(),
                )
            } else {
                let cleaned = service.clean_broker(&cluster, &broker);
                (
                    response_code::SUCCESS,
                    serde_json::json!({ "cleaned": cleaned, "brokerName": broker }).to_string(),
                )
            }
        }
        request_code::CONTROLLER_APPLY_BROKER_ID => {
            let id = ext
                .get("brokerId")
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or_else(|| service.state().next_broker_id());
            if broker.is_empty() {
                (
                    response_code::SYSTEM_ERROR,
                    serde_json::json!({ "error": "brokerName is required" }).to_string(),
                )
            } else {
                service.register_broker(crate::BrokerIdentity::new(&cluster, &broker));
                let assigned = service
                    .state_mut()
                    .apply_broker_id(crate::BrokerIdentity::new(&cluster, &broker), id);
                (
                    response_code::SUCCESS,
                    serde_json::json!({ "brokerId": assigned }).to_string(),
                )
            }
        }
        request_code::GET_CONTROLLER_CONFIG => {
            let snapshot = service.state().snapshot();
            let config: serde_json::Map<String, serde_json::Value> = service
                .config()
                .iter()
                .map(|(key, value)| (key.clone(), serde_json::json!(value)))
                .collect();
            (
                response_code::SUCCESS,
                serde_json::json!({
                    "backend": "http+remoting",
                    "leader": snapshot.leader.map(|broker| broker.broker_name),
                    "epoch": snapshot.epoch,
                    "replicas": snapshot.replicas.len(),
                    "config": config,
                })
                .to_string(),
            )
        }
        request_code::CONTROLLER_GET_METADATA_INFO => {
            let state = service.state();
            (
                response_code::SUCCESS,
                serde_json::json!({
                    "leader": state.leader(),
                    "epoch": state.epoch(),
                })
                .to_string(),
            )
        }
        code if code == mq_protocol::dledger_code::METADATA => {
            let body = dledger_request_body(&request);
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                service.state().epoch(),
                200,
                serde_json::json!({
                    "peers": service
                        .config()
                        .get("peers")
                        .map(|value| dledger_peers(value))
                        .unwrap_or_default()
                }),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::HEART_BEAT => {
            let body = dledger_request_body(&request);
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                service.state().epoch(),
                200,
                serde_json::json!({}),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::VOTE => {
            let body = dledger_request_body(&request);
            let request_term = body
                .get("term")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let current = service.state().epoch();
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let candidate = body
                .get("candidateId")
                .or_else(|| body.get("remoteId"))
                .and_then(|value| value.as_str())
                .unwrap_or("");
            let candidate_last = body
                .get("lastIndex")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let candidate_last_term = body
                .get("lastTerm")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let local_last_index = service.raft().last_index();
            let local_last_term = service
                .raft()
                .entry(local_last_index)
                .map(|entry| entry.term)
                .unwrap_or(0);
            let up_to_date = candidate_last_term > local_last_term
                || (candidate_last_term == local_last_term && candidate_last >= local_last_index);
            let vote = if request_term >= current
                && up_to_date
                && service.dledger_vote(request_term, candidate)
            {
                "PASS"
            } else {
                "REJECT"
            };
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                current.max(request_term),
                200,
                serde_json::json!({ "voteResult": vote }),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::APPEND => {
            let body = dledger_request_body(&request);
            let payload = body
                .get("body")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .map(|value| value.to_string())
                .or_else(|| service.config().get("selfId").cloned())
                .unwrap_or_else(|| "mq-rust-controller".to_string());
            let leader = service
                .state()
                .leader()
                .map(|broker| broker.broker_name.clone());
            let lease_enabled = service.config().contains_key("leaseMs");
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|duration| duration.as_millis() as u64)
                .unwrap_or(0);
            let lease_ok = service.leader_lease_valid(now_ms, lease_enabled);
            let allowed = leader.as_deref() == Some(local.as_str()) && lease_ok;
            if !allowed {
                let reply = dledger_reply(
                    &body,
                    &local,
                    leader,
                    service.state().epoch(),
                    404,
                    serde_json::json!({}),
                );
                let mut response = RemotingCommand::response(response_code::SUCCESS, opaque);
                response.body = reply.into_bytes().into();
                return response;
            }
            let push_enabled = service
                .config()
                .get("push")
                .is_some_and(|value| value == "1" || value == "true");
            let peers = service
                .config()
                .get("peers")
                .map(|value| dledger_peers(value))
                .unwrap_or_default();
            let index = service.raft_mut().propose(&payload);
            service.persist_now();
            applier(payload.clone().into_bytes());
            if push_enabled {
                let group = body
                    .get("group")
                    .and_then(|value| value.as_str())
                    .unwrap_or("mq-rust-dledger");
                let term = service
                    .raft()
                    .entry(index)
                    .map(|entry| entry.term)
                    .unwrap_or(1);
                for (peer_id, address) in peers {
                    let address = address.as_str().unwrap_or("").to_string();
                    if peer_id == local || address.is_empty() {
                        continue;
                    }
                    let _ =
                        send_dledger_push(&address, group, &local, &local, index, term, &payload);
                }
            }
            let reply = dledger_reply(
                &body,
                &local,
                leader,
                service.state().epoch(),
                200,
                serde_json::json!({ "index": index, "pos": index }),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::PUSH => {
            let body = dledger_request_body(&request);
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let entry = body.get("entry").cloned().unwrap_or(serde_json::json!({}));
            let index = entry
                .get("index")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let term = entry
                .get("term")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let command = entry
                .get("body")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string();
            let leader = body
                .get("leaderId")
                .and_then(|value| value.as_str())
                .unwrap_or("controller");
            let commit = body
                .get("commitIndex")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let prev_index = index.saturating_sub(1);
            let prev_term = service
                .raft()
                .entry(prev_index)
                .map(|entry| entry.term)
                .unwrap_or(0);
            let (accepted, last_index) = if index > 0 {
                let (_, ok, last) = service.raft_mut().append_entries(
                    term,
                    leader,
                    prev_index,
                    prev_term,
                    vec![crate::raft::LogEntry {
                        index,
                        term,
                        command: command.clone(),
                    }],
                    commit,
                );
                (ok, last)
            } else {
                (false, service.raft().last_index())
            };
            if accepted {
                service.persist_now();
                applier(command.clone().into_bytes());
            }
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                service.state().epoch(),
                if accepted { 200 } else { 305 },
                serde_json::json!({
                    "index": last_index,
                    "beginIndex": index,
                    "endIndex": index,
                    "count": if accepted { 1 } else { 0 },
                }),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::GET
            || code == mq_protocol::dledger_code::PULL =>
        {
            let body = dledger_request_body(&request);
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let begin = body
                .get("beginIndex")
                .and_then(|value| value.as_u64())
                .unwrap_or(0);
            let max = body
                .get("maxSize")
                .and_then(|value| value.as_u64())
                .unwrap_or(32)
                .min(100) as usize;
            let max = if max == 0 { 32 } else { max };
            let mut entries = Vec::new();
            for index in begin..begin + max as u64 {
                let Some(entry) = service.raft().entry(index) else {
                    break;
                };
                entries.push(serde_json::json!({
                    "magic": 0,
                    "size": entry.command.len(),
                    "index": entry.index,
                    "term": entry.term,
                    "pos": entry.index,
                    "channel": 0,
                    "chainCrc": 0,
                    "bodyCrc": 0,
                    "body": entry.command,
                }));
            }
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                service.state().epoch(),
                200,
                serde_json::json!({ "entries": entries }),
            );
            (response_code::SUCCESS, reply)
        }
        code if code == mq_protocol::dledger_code::LEADERSHIP_TRANSFER => {
            let body = dledger_request_body(&request);
            let local = body
                .get("localId")
                .and_then(|value| value.as_str())
                .unwrap_or("mq-rust-controller");
            let reply = dledger_reply(
                &body,
                local,
                service
                    .state()
                    .leader()
                    .map(|broker| broker.broker_name.clone()),
                service.state().epoch(),
                200,
                serde_json::json!({}),
            );
            (response_code::SUCCESS, reply)
        }
        _ => (
            response_code::SYSTEM_ERROR,
            serde_json::json!({"error": "unsupported controller request"}).to_string(),
        ),
    };
    let mut response = RemotingCommand::response(code, opaque);
    response.body = body.into_bytes().into();
    response
}

/// Push one accepted entry to a follower endpoint (blocking).
#[allow(clippy::too_many_arguments)]
fn send_dledger_push(
    addr: &str,
    group: &str,
    local_id: &str,
    leader_id: &str,
    index: u64,
    term: u64,
    body: &str,
) -> bool {
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return false;
    };
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .ok();
    let mut request = RemotingCommand::request(mq_protocol::dledger_code::PUSH, 1);
    let payload = serde_json::json!({
        "group": group,
        "localId": local_id,
        "leaderId": leader_id,
        "commitIndex": index,
        "entry": { "index": index, "term": term, "body": body },
    });
    let Ok(bytes) = serde_json::to_vec(&payload) else {
        return false;
    };
    request.body = bytes.into();
    let Ok(encoded) = request.encode() else {
        return false;
    };
    if stream.write_all(&encoded).is_err() {
        return false;
    }
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let Ok(read) = stream.read(&mut chunk) else {
            return false;
        };
        if read == 0 {
            return false;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buffer) {
            let Ok(response) = RemotingCommand::decode(frame) else {
                return false;
            };
            let reply: serde_json::Value =
                serde_json::from_slice(&response.body).unwrap_or_default();
            return reply["code"] == 200;
        }
    }
}

fn dledger_peers(value: &str) -> serde_json::Map<String, serde_json::Value> {
    let mut peers = serde_json::Map::new();
    for pair in value.split(';').filter(|pair| !pair.is_empty()) {
        let split = pair.split_once('@').or_else(|| pair.split_once('-'));
        if let Some((id, address)) = split {
            peers.insert(id.to_string(), serde_json::json!(address));
        }
    }
    peers
}

fn dledger_request_body(request: &RemotingCommand) -> serde_json::Value {
    if request.body.is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_slice(&request.body).unwrap_or_else(|_| serde_json::json!({}))
    }
}

fn dledger_reply(
    request: &serde_json::Value,
    local_id: &str,
    leader: Option<String>,
    term: u64,
    code: i32,
    extra: serde_json::Value,
) -> String {
    let mut reply = serde_json::json!({
        "group": request.get("group").cloned().unwrap_or(serde_json::json!("")),
        "remoteId": request.get("remoteId").cloned().unwrap_or(serde_json::json!("")),
        "localId": local_id,
        "leaderId": leader.unwrap_or_default(),
        "term": term,
        "code": code,
    });
    if let (Some(reply), Some(extra)) = (reply.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            reply.insert(key.clone(), value.clone());
        }
    }
    reply.to_string()
}

#[cfg(test)]
mod tests {
    use super::serve_remoting;
    use crate::service::ControllerService;
    use bytes::BytesMut;
    use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
    use std::io::{Read, Write};
    use std::sync::{Arc, Mutex};

    fn call(stream: &mut std::net::TcpStream, cmd: RemotingCommand) -> RemotingCommand {
        let opaque = cmd.opaque;
        stream.write_all(&cmd.encode().unwrap()).unwrap();
        let mut buffer = BytesMut::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            let read = stream.read(&mut chunk).unwrap();
            assert!(read > 0);
            buffer.extend_from_slice(&chunk[..read]);
            while let Some(frame) = decode_frame(&mut buffer).unwrap() {
                let response = RemotingCommand::decode(frame).unwrap();
                if response.is_response() && response.opaque == opaque {
                    return response;
                }
            }
        }
    }

    #[test]
    fn remoting_registers_and_elects() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let service = Arc::new(Mutex::new(ControllerService::new()));
        std::thread::spawn(move || {
            let _ = serve_remoting(listener, service);
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut stream = std::net::TcpStream::connect(addr).unwrap();

        let mut register = RemotingCommand::request(request_code::CONTROLLER_REGISTER_BROKER, 1);
        register.put_ext("cluster", "c");
        register.put_ext("brokerName", "b1");
        let response = call(&mut stream, register);
        assert_eq!(response.code, response_code::SUCCESS);
        assert!(String::from_utf8_lossy(&response.body).contains("registered"));

        let mut elect = RemotingCommand::request(request_code::CONTROLLER_ELECT_MASTER, 2);
        elect.put_ext("cluster", "c");
        elect.put_ext("brokerName", "b1");
        elect.put_ext("epoch", "1");
        let response = call(&mut stream, elect);
        assert_eq!(response.code, response_code::SUCCESS);

        let info = call(
            &mut stream,
            RemotingCommand::request(request_code::CONTROLLER_GET_REPLICA_INFO, 3),
        );
        assert_eq!(info.code, response_code::SUCCESS);
        assert!(String::from_utf8_lossy(&info.body).contains("b1"));

        let sync = call(
            &mut stream,
            RemotingCommand::request(request_code::CONTROLLER_GET_SYNC_STATE_DATA, 4),
        );
        assert_eq!(sync.code, response_code::SUCCESS);
        let body = String::from_utf8_lossy(&sync.body);
        assert!(body.contains("syncStateSet"), "{body}");
        assert!(body.contains("b1"), "{body}");

        let next = call(
            &mut stream,
            RemotingCommand::request(request_code::CONTROLLER_GET_NEXT_BROKER_ID, 5),
        );
        assert_eq!(next.code, response_code::SUCCESS);
        assert!(String::from_utf8_lossy(&next.body).contains("nextBrokerId"));

        let mut apply = RemotingCommand::request(request_code::CONTROLLER_APPLY_BROKER_ID, 6);
        apply.put_ext("cluster", "c");
        apply.put_ext("brokerName", "b2");
        apply.put_ext("brokerId", "5");
        let applied = call(&mut stream, apply);
        assert_eq!(applied.code, response_code::SUCCESS);
        assert!(String::from_utf8_lossy(&applied.body).contains("brokerId"));

        let next = call(
            &mut stream,
            RemotingCommand::request(request_code::CONTROLLER_GET_NEXT_BROKER_ID, 7),
        );
        assert!(
            String::from_utf8_lossy(&next.body).contains("6"),
            "{next:?}"
        );
        let mut register = RemotingCommand::request(request_code::CONTROLLER_REGISTER_BROKER, 8);
        register.put_ext("cluster", "c");
        register.put_ext("brokerName", "b3");
        assert_eq!(call(&mut stream, register).code, response_code::SUCCESS);

        let mut alter = RemotingCommand::request(request_code::CONTROLLER_ALTER_SYNC_STATE_SET, 9);
        alter.put_ext("cluster", "c");
        alter.put_ext("syncStateSet", "b1");
        let altered = call(&mut stream, alter);
        assert_eq!(altered.code, response_code::SUCCESS);
        let body = String::from_utf8_lossy(&altered.body);
        assert!(body.contains("b1"), "{body}");
        assert!(!body.contains("b3"), "{body}");
        let mut clean = RemotingCommand::request(request_code::CLEAN_BROKER_DATA, 10);
        clean.put_ext("cluster", "c");
        clean.put_ext("brokerName", "b3");
        let cleaned = call(&mut stream, clean);
        assert_eq!(cleaned.code, response_code::SUCCESS);
        assert!(
            String::from_utf8_lossy(&cleaned.body).contains("true"),
            "{cleaned:?}"
        );
        let mut config = RemotingCommand::request(request_code::UPDATE_CONTROLLER_CONFIG, 11);
        config.body = b"{\"maxBrokers\":\"8\"}".to_vec().into();
        let updated = call(&mut stream, config);
        assert_eq!(updated.code, response_code::SUCCESS);
        let read = call(
            &mut stream,
            RemotingCommand::request(request_code::GET_CONTROLLER_CONFIG, 12),
        );
        assert!(String::from_utf8_lossy(&read.body).contains("maxBrokers"));

        let mut role = RemotingCommand::request(request_code::NOTIFY_BROKER_ROLE_CHANGED, 13);
        role.put_ext("cluster", "c");
        role.put_ext("brokerName", "b3");
        role.put_ext("role", "master");
        let changed = call(&mut stream, role);
        assert_eq!(changed.code, response_code::SUCCESS);
        assert!(String::from_utf8_lossy(&changed.body).contains("true"));
        let cache = call(
            &mut stream,
            RemotingCommand::request(request_code::GET_BROKER_EPOCH_CACHE, 14),
        );
        assert_eq!(cache.code, response_code::SUCCESS);
        let body = String::from_utf8_lossy(&cache.body);
        assert!(body.contains("epochCache"), "{body}");
        assert!(body.contains("b1"), "{body}");
        let mut beat = RemotingCommand::request(mq_protocol::dledger_code::HEART_BEAT, 15);
        beat.body = br#"{"group":"g","localId":"n1","remoteId":"n2"}"#.to_vec().into();
        let reply = call(&mut stream, beat);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], 200);
        assert_eq!(body["group"], "g");

        let mut append = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 16);
        append.body = br#"{"group":"g","localId":"b3","term":1,"body":"hello"}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, append);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(body["index"].as_u64().is_some(), "{body}");

        let mut wrong = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 19);
        wrong.body = br#"{"group":"g","localId":"n9","term":1,"body":"x"}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, wrong);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], 404, "{body}");
        let mut get = RemotingCommand::request(mq_protocol::dledger_code::GET, 17);
        get.body = br#"{"group":"g","localId":"n1","beginIndex":1,"maxSize":0}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, get);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let entries = body["entries"].as_array().unwrap();
        assert!(!entries.is_empty(), "{body}");
        let mut push = RemotingCommand::request(mq_protocol::dledger_code::PUSH, 18);
        push.body = br#"{"group":"g","localId":"n1","leaderId":"n1","commitIndex":0,"entry":{"index":2,"term":2,"body":"cHVzaA=="}}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, push);
        assert_eq!(reply.code, response_code::SUCCESS);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], 200, "{body}");
        let mut slave = RemotingCommand::request(request_code::NOTIFY_BROKER_ROLE_CHANGED, 20);
        slave.put_ext("cluster", "c");
        slave.put_ext("brokerName", "b3");
        slave.put_ext("role", "slave");
        assert_eq!(call(&mut stream, slave).code, response_code::SUCCESS);

        let mut no_leader = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 21);
        no_leader.body = br#"{"group":"g","localId":"b3","term":1,"body":"x"}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, no_leader);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], 404, "{body}");

        let mut master = RemotingCommand::request(request_code::NOTIFY_BROKER_ROLE_CHANGED, 22);
        master.put_ext("cluster", "c");
        master.put_ext("brokerName", "b1");
        master.put_ext("role", "master");
        assert_eq!(call(&mut stream, master).code, response_code::SUCCESS);

        let mut new_leader = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 23);
        new_leader.body = br#"{"group":"g","localId":"b1","term":1,"body":"y"}"#
            .to_vec()
            .into();
        let reply = call(&mut stream, new_leader);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["code"], 200, "{body}");
    }

    #[test]
    fn applier_receives_accepted_appends() {
        use std::sync::{Arc, Mutex};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let service = Arc::new(Mutex::new(ControllerService::new()));
        {
            let mut guard = service.lock().unwrap();
            let register = r#"{"cluster":"c","broker":"n1"}"#;
            guard.handle("POST", "/register", register);
            let elect = r#"{"cluster":"c","broker":"n1","epoch":1}"#;
            guard.handle("POST", "/elect", elect);
        }
        let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&received);
        let applier: Arc<dyn Fn(Vec<u8>) + Send + Sync> =
            Arc::new(move |payload| sink.lock().unwrap().push(payload));
        std::thread::spawn(move || {
            let _ = crate::remoting::serve_remoting_with_applier(listener, service, applier);
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        let mut append = RemotingCommand::request(mq_protocol::dledger_code::APPEND, 1);
        append.body = br#"{"group":"g","localId":"n1","term":1,"body":"hello"}"#
            .to_vec()
            .into();
        let response = call(&mut stream, append);
        assert_eq!(response.code, response_code::SUCCESS);
        assert_eq!(received.lock().unwrap().as_slice(), &[b"hello".to_vec()]);
    }
}
