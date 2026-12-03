# R539 · Raft RPC 超时 2s → 5s（可配）

> 日期：2026-12-03  
> 结果：复制 RPC 超时改为 `MQ_RAFT_RPC_TIMEOUT_MS`，默认 5000ms；原来硬编码 2s，在高负载 600s 中大量 `Unreachable: raft rpc timeout`。

---

## 1. 现场

R537 600s broker-1 日志：

```text
ReplicationCore recv RPCError: Unreachable node: raft rpc timeout
update progress error: Unreachable node: raft rpc timeout
```

频繁出现，伴随 `leader_changes=3`。

## 2. 变更

```rust
tokio::time::timeout(rpc_timeout(), exchange(...))
```

```text
MQ_RAFT_RPC_TIMEOUT_MS  默认 5000
```

- 原来 2s，复制大批量/宿主 I/O 抖动时容易超时；
- 5s 给复制更多余量；
- 可按环境调整。

## 3. 代价

- 真正故障时识别变慢；
- 与 15s 选举超时配合，需保持 RPC timeout < election_min。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 600s 下 `raft rpc timeout` 次数是否下降；
- leader_changes 是否减少；
- 故障切换时间。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
