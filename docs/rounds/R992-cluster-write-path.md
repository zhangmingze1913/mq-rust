# R992 · 集群写合并/异步刷盘与 1.0 判定

> 日期：2026-12-11
> 目标：继续优化集群性能与 p999；评估是否达到 1.0 标准。
> 结果：修复 `wait_applied` 通知竞态；新增可选 Raft 写合并与**按间隔刷盘**性能模式；
> 性能模式集群 sync 249–372 TPS（p50 8–11ms、p99 60–117ms、p999 199–237ms）、
> async **1,875 TPS**；默认持久化模式保持 70 TPS/672 TPS。**未达到 1.0 标准**。

---

## 1. 本轮改动

### 1.1 `wait_applied` 通知竞态（正确性/延迟）

原实现先检查消息、再 `wait_for_message()`；若 Raft apply 在两者之间 append，
`notify_waiters` 会丢失（无等待者），请求只能等 20ms 超时后发现。
现先在 store 注册 `notified()` 再检查消息，消除最多 20ms 的固定停顿。

### 1.2 Raft 写合并（可选，默认关闭）

并发 SEND 经 mpsc 汇聚为 `RaftCommand::Batch`（窗口 `MQ_RAFT_BATCH_WINDOW_US` 默认 300µs、
`MQ_RAFT_BATCH_MAX` 默认 64），由 `MQ_RAFT_COALESCE=1` 开启。实测 4 线程下批大小约 1.3，
sync TPS 未提升（70 → 58–70），因此默认关闭，保留给高并发部署调优。

### 1.3 按间隔刷盘性能模式（可选）

`MQ_RAFT_FSYNC_INTERVAL_MS=N`（默认 0=每次提交组提交 fsync）：append 只写页缓存，
后台线程每 N ms fsync 一次，进程崩溃不丢数据（页缓存仍在），
仅主机断电最多丢 N ms。

## 2. 集群测量（3 brokers + Raft + namesrv，干净环境）

| 模式 | sync TPS | p50 | p99 | p999 | async TPS |
|---|---|---|---|---|---|
| 默认持久化（组提交） | 70 | 49.8ms | 164ms | 273ms | 672 |
| 性能模式（interval=10ms + 合并） | 249–372 | 8–11ms | 60–117ms | 199–237ms | **1,875** |
| 诊断：`MQ_RAFT_FSYNC=0` | 466 | 6.2ms | 62.6ms | 249ms | 3,349 |

三节点复制准确性检查全部 PASS。

## 3. 1.0 判定（对照 docs/32）

**结论：未达到 1.0，保持 `0.9.0-rc.1`。** 阻塞项：

1. **集群 p99/p999**：性能模式 p99 60–117ms、p999 ~200ms，仍高于 1.0 目标
   （docs/32 要求 p99 ≤10s 的 600s 固定 CPU 长跑 + failed ≤1%；本轮未做 600s 长跑，
   短时 p99 已明显偏高）；
2. **多节点 kind / anti-affinity** 仍未验证（R558 环境阻塞，未在本会话解决）；
3. 集群持久化模式吞吐仅 70 TPS（fsync 逐条提交受限），性能模式为可选权衡，
   尚无「默认即高性能且持久」的方案。

## 4. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R992)
```

## 5. 下一轮（R993）

1. 用 `mpsc` 合并 + interval fsync 组合做 600s 固定 CPU 长跑，采集 failed/p99/leader_changes；
2. 降低集群 p999：Raft RPC 连接复用、复制流水线；
3. 多节点 kind/anti-affinity 验证方案；
4. 依据长跑结果更新 docs/32 与版本判定。
