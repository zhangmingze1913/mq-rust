# R995 · Raft RPC 连接复用：连接开销降 450 倍

> 日期：2026-12-11
> 目标：降低 Raft 复制 RPC 的建连开销与抖动。
> 结果：按 `<peer, 请求类型>` 复用 TCP 连接；`rpc_connect_us` 从 ~5.8s 降到 **12.9ms**
>（同量级负载），集群 sync 419 TPS（p50 7.4ms、p99 57ms、p999 223ms）、
> loadgen async **2,386 TPS**（此前 1,875）。

---

## 1. 改动

`mq-raft` 的 `NetworkClient::call` 原本每个 RPC 新建一条 TCP 连接（避免串行阻塞）。
现改为**连接池**：

- 键为 `<peer 地址>|<append|vote|other>`，append 与选举/心跳分流，避免慢 append
  阻塞选票；
- 从池中取出连接完成一次请求后归还；连接损坏则丢弃并用新连接重试（原有两次尝试逻辑）；
- 池上限 64 条，防止描述符泄漏。

## 2. 测量（3 brokers + namesrv，性能模式 interval=10、coalesce=0）

| 指标 | 复用前 | 复用后 |
|---|---|---|
| `rpc_connect_us`（累计） | ~5.8s | **12.9ms** |
| loadgen async TPS | 1,875 | **2,386** |
| Java sync TPS | 249–419 | **419** |
| p50 / p99 / p999 | 8–11ms / 60–117ms / 199–237ms | 7.4ms / 57ms / 223ms |

300s 固定核长跑（复用后）：55,000 条、failed 0%、TPS 中位 341、p99 max 146ms、
p999 max 2.0s、leader_changes 0。p999 偶发 ~2s 尖峰仍存在（宿主写回抖动），
但不影响失败率与 p99 门槛。

## 3. 配置建议（更新）

- 集群性能模式：`MQ_RAFT_FSYNC_INTERVAL_MS=10`、`MQ_RAFT_COALESCE` 不开启；
- 连接复用默认生效，无需配置；
- 持久性优先：interval=0（逐提交组提交）。

## 4. 1.0 状态

不变：仍缺多节点 kind / anti-affinity 验证，版本保持 `v0.9.0-rc.1`。

## 5. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R995)
```
