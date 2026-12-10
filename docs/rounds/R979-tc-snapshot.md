# R979 · TC Raft 快照传输补全 + 边界场景（矩阵 36/36）

> 日期：2026-12-10
> 目标：① 未完成部分（TC 快照）；② 业务边界场景；③ 验证与交付。
> 结果：`mq-tc` TCP Raft 传输**实现 InstallSnapshot**（此前直接返回
> "snapshot transfer not enabled"）；新增事务回滚、消费重投两个场景，
> 4.9.8 矩阵 **36/36**，5.x **7/7**，测试 **353**。

---

## 1. TC Raft 快照传输

- 旧：`crates/mq-tc/src/tcp.rs` 的 `RaftNetworkV2::full_snapshot` 直接返回
  `Unreachable("snapshot transfer not enabled")`；配置沿用 openraft 默认快照策略，
  慢副本一旦落后到需要快照就会复制失败（未完成项）；
- 新：新增 `RpcRequest::Snapshot(SnapshotRpc { vote, meta, data })` 与
  `RpcResponse::Snapshot(Result<SnapshotResponse, String>)`，
  - 发送端读取本地快照字节并单次 RPC 传输（TC 状态很小，无需分块）；
  - 接收端重建 `Snapshot` 并调用 `raft.install_full_snapshot`；
  - 失败映射为 `StreamingError::Unreachable`，与 mq-raft 的模式一致；
- `SnapshotRpc` 为 `pub`（公开枚举变体的字段类型不能更私有，clippy/rustc 已校验）；
- TC 进程内网络原本就有快照直传实现，本次补齐的是 TCP 集群路径。

## 2. 业务边界场景（+2）

| 场景 | 验证点 | 结果 |
|---|---|---|
| `transaction_rollback` | `ROLLBACK_MESSAGE` 的事务消息不得投递 | PASS received=0 |
| `consume_retry_redelivery` | 首次返回 `RECONSUME_LATER` 后必须重投 | PASS redelivered=3 delivered=6（30s） |

`consume_retry_redelivery` 断言收紧为"每条消息至少投递两次"（共 6 次），
实测 30s 完成，证明重试链路真实生效而非仅触发一次。

## 3. 验证

```text
cargo test --workspace → 353 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=353）
java-matrix（4.9.8）→ 36 passed / 0 failed
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=353, round=R979)
```

## 4. 下一轮（R980）

1. TC 快照路径的端到端集群测试（触发快照 + 落后副本追赶）或明确的测试策略说明；
2. 消费限流（pullThreshold）、事务回查次数等剩余边界；
3. 用 `perf-drift` 归一化指标做最终性能复核与交付汇总。
