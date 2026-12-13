//! JSON service facade over the controller state machine.
//! controller 状态机的 JSON 服务门面。
//!
//! This is transport-agnostic on purpose: the same request/response mapping can be
//! served over HTTP or the Remoting controller protocol later. The broker's admin
//! endpoints still use their file-based state; wiring them to this service is a
//! separate step.
//! 本模块刻意与传输解耦：同一套请求/响应映射后续可用于 HTTP 或 Remoting controller
//! 协议。broker 管理端点仍使用文件式状态；接入本服务是后续步骤。

use serde_json::{json, Value};
use std::time::Duration;

use crate::{BrokerIdentity, ControllerState, ReplicaState};

/// Request handler over one ControllerState.
/// 基于单个 ControllerState 的请求处理器。
#[derive(Debug, Default)]
pub struct ControllerService {
    state: ControllerState,
}

impl ControllerService {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state(&self) -> &ControllerState {
        &self.state
    }

    /// Handle one JSON request. `method` is GET/POST; unknown routes are 404.
    /// 处理一个 JSON 请求；未知路由返回 404。
    pub fn handle(&mut self, method: &str, path: &str, body: &str) -> (u16, Value) {
        match (method, path) {
            ("POST", "/register") => match parse_broker(body) {
                Some(broker) => {
                    self.state.register(broker.clone());
                    (
                        200,
                        json!({
                            "registered": broker,
                            "leader": self.state.leader(),
                            "epoch": self.state.epoch(),
                        }),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/offline") => match parse_broker(body) {
                Some(broker) => {
                    let found = self.state.set_state(&broker, ReplicaState::Offline);
                    (
                        if found { 200 } else { 404 },
                        json!({"offline": broker, "found": found}),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/heartbeat") => match parse_broker(body) {
                Some(broker) => {
                    let known = self.state.heartbeat(&broker);
                    (
                        if known { 200 } else { 404 },
                        json!({"heartbeat": known, "broker": broker}),
                    )
                }
                None => (400, json!({"error": "cluster and broker are required"})),
            },
            ("POST", "/expire") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let timeout_ms = request
                    .get("timeout_ms")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(0);
                let expired = self.state.expire_stale(Duration::from_millis(timeout_ms));
                (
                    200,
                    json!({
                        "expired": expired,
                        "leader": self.state.leader(),
                        "epoch": self.state.epoch(),
                    }),
                )
            }
            ("POST", "/elect") => {
                let Ok(request) = serde_json::from_str::<Value>(body) else {
                    return (400, json!({"error": "invalid json"}));
                };
                let Some(broker) = parse_broker(body) else {
                    return (400, json!({"error": "cluster and broker are required"}));
                };
                let epoch = request.get("epoch").and_then(|value| value.as_u64());
                let Some(epoch) = epoch else {
                    return (400, json!({"error": "epoch is required"}));
                };
                if self.state.elect(broker, epoch) {
                    (
                        200,
                        json!({"leader": self.state.leader(), "epoch": self.state.epoch()}),
                    )
                } else {
                    (
                        409,
                        json!({
                            "error": "election rejected",
                            "leader": self.state.leader(),
                            "epoch": self.state.epoch(),
                        }),
                    )
                }
            }
            ("GET", "/leader") => (
                200,
                json!({
                    "leader": self.state.leader(),
                    "epoch": self.state.epoch(),
                    "online": self.state.online_replicas(),
                }),
            ),
            _ => (404, json!({"error": "not found"})),
        }
    }
}

fn parse_broker(body: &str) -> Option<BrokerIdentity> {
    let request: Value = serde_json::from_str(body).ok()?;
    let cluster = request.get("cluster")?.as_str()?;
    let broker = request.get("broker")?.as_str()?;
    if cluster.is_empty() || broker.is_empty() {
        return None;
    }
    Some(BrokerIdentity::new(cluster, broker))
}

#[cfg(test)]
mod tests {
    use super::ControllerService;
    use serde_json::json;

    #[test]
    fn register_elect_and_read_leader() {
        let mut service = ControllerService::new();
        let (status, body) = service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        assert_eq!(status, 200);
        assert_eq!(body["leader"], json!(null));

        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 1}).to_string(),
        );
        assert_eq!(status, 200);
        assert_eq!(body["epoch"], json!(1));

        let (status, body) = service.handle("GET", "/leader", "");
        assert_eq!(status, 200);
        assert_eq!(body["leader"]["broker_name"], json!("b1"));
        assert_eq!(body["online"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn stale_epoch_is_rejected() {
        let mut service = ControllerService::new();
        service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 5}).to_string(),
        );
        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 5}).to_string(),
        );
        assert_eq!(status, 409);
        assert_eq!(body["epoch"], json!(5));
    }

    #[test]
    fn offline_replica_cannot_be_elected() {
        let mut service = ControllerService::new();
        service.handle(
            "POST",
            "/register",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        let (status, _) = service.handle(
            "POST",
            "/offline",
            &json!({"cluster": "c", "broker": "b1"}).to_string(),
        );
        assert_eq!(status, 200);
        let (status, body) = service.handle(
            "POST",
            "/elect",
            &json!({"cluster": "c", "broker": "b1", "epoch": 1}).to_string(),
        );
        assert_eq!(status, 409);
        assert_eq!(body["leader"], json!(null));
    }
}
