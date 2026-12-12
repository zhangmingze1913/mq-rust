//! mq-broker: RocketMQ-compatible Remoting/gRPC broker, storage and Raft.
//! mq-broker：兼容 RocketMQ 的 Remoting/gRPC Broker、存储编排与 Raft 复制。
//!
//! The Remoting port serves the 4.9.8 protocol, the gRPC port serves 5.x calls,
//! and the admin/metrics ports expose operational state. In cluster mode writes
//! go through the broker-local Raft group, apply to CommitLog/ConsumeQueue, and
//! only the leader registers with the nameserver.
//! Remoting 端口处理 4.9.8 协议，gRPC 端口处理 5.x 调用，admin/metrics 端口提供
//! 运维状态；集群模式下写入经本机 Raft 组提交并 apply 到 CommitLog/ConsumeQueue，
//! 且仅 leader 注册到 nameserver。

#![recursion_limit = "256"]

use mq_common::{BrokerConfig, BrokerRole};

pub mod acl;
pub mod admin;
pub mod audit;
pub mod commitlog4x;
pub mod connections;
pub mod controller;
pub mod filter;
pub mod grpc;
pub mod grpc_auth;
pub mod hmac;
pub mod inbox;
pub mod metrics;
pub mod pop;
pub mod server;
pub mod store;
pub mod tc;
pub mod tc_outbox;
pub mod trace;

#[derive(Debug, Clone)]
pub struct Broker {
    pub config: BrokerConfig,
}

impl Broker {
    pub fn new(config: BrokerConfig) -> Self {
        Self { config }
    }

    pub fn describe(&self) -> String {
        format!(
            "broker={} cluster={} id={} role={:?} listen={}",
            self.config.name,
            self.config.cluster,
            self.config.broker_id,
            self.config.role,
            self.config.listen_port
        )
    }

    pub fn is_master(&self) -> bool {
        !matches!(self.config.role, BrokerRole::Slave)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_broker_is_master() {
        let b = Broker::new(BrokerConfig::default());
        assert!(b.is_master());
        assert!(b.describe().contains("broker-a"));
    }
}
