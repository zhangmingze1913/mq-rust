# R365 · Broker 名称/集群可配置

> 日期：2026-12-01  
> 结果：`--broker-id` 与新增 `--cluster` 进入 BrokerConfig，ClusterInfo/RuntimeInfo/OffsetTable 不再硬编码 `broker-a`。

---

## 1. 变更

BrokerConfig：

```text
broker_name: String
cluster: String
```

CLI：

```text
--broker-id broker-a
--cluster DefaultCluster
```

使用位置：

- GET_BROKER_CLUSTER_INFO（brokerAddrTable/clusterAddrTable）；
- GET_BROKER_RUNTIME_INFO；
- GET_CONSUME_STATS / offsetTable 的 MessageQueue JSON key。

## 2. 验证

```text
mq-broker lib: 55 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍单 broker 表；
- 未用 Java Admin 实测；
- broker_id 原语义即 brokerName，未新增别名。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
