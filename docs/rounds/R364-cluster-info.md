# R364 · Remoting GET_BROKER_CLUSTER_INFO

> 日期：2026-12-01  
> 结果：Broker 处理 `GET_BROKER_CLUSTER_INFO(106)`，返回 RocketMQ `ClusterInfo` JSON。

---

## 1. 响应

```json
{
  "brokerAddrTable": {
    "broker-a": {
      "brokerName": "broker-a",
      "brokerAddrs": { "0": "127.0.0.1:10921" }
    }
  },
  "clusterAddrTable": { "DefaultCluster": ["broker-a"] }
}
```

地址使用 `listen.ip():store_port`。

## 2. 验证

```text
workspace: 120 项通过
cargo fmt / clippy: 通过
```

未用 Java `fetchBrokerClusterInfo` 实测。

## 3. 边界

- brokerName/cluster 仍固定 `broker-a`/`DefaultCluster`；
- 单 broker 表，不聚合集群；
- 未实现 `GET_ROUTEINFO_BY_TOPIC`。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
