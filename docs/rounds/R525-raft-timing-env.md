# R525 · Raft 心跳/选举超时可配置

> 日期：2026-12-03  
> 结果：新增 `MQ_RAFT_HEARTBEAT_MS`、`MQ_RAFT_ELECTION_MIN_MS`、`MQ_RAFT_ELECTION_MAX_MS`；默认仍为 1000/5000/10000。

---

## 1. 现场

R524 第 3 轮退化时 `/raft/state`：

```text
leader=3 leader_changes=2/3
apply_slow=3/5
writer_recv_us=11–14s
persist_us=11–15s
```

- 写入期间发生 leader 切换；
- `writer_recv_us` 占主导（等 CommitWriter 返回）；
- 长 I/O 停顿超过 5s 选举下限，触发重新选主，进一步拖慢。

## 2. 变更

```rust
MQ_RAFT_HEARTBEAT_MS       默认 1000
MQ_RAFT_ELECTION_MIN_MS    默认 5000（至少 2×heartbeat）
MQ_RAFT_ELECTION_MAX_MS    默认 10000（至少 min+1000）
```

便于在慢盘/高负载环境调大，减少无谓选主；默认行为不变。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 后续

- 用 `MQ_RAFT_ELECTION_MIN_MS=15000` 复测第 3 轮退化；
- 观察 leader_changes 是否下降；
- 评估故障切换时间变长的代价。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
