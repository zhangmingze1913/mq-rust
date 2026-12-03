# R555 · P2：`MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP` 可配

> 日期：2026-12-03  
> 结果：`max_in_snapshot_log_to_keep` 从硬编码 1,000,000 改为环境变量，默认不变；用于安全 purge 实验。

---

## 1. 变更

```rust
max_in_snapshot_log_to_keep: env_ms(
    "MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP",
    1_000_000,
),
```

- 默认仍为 1,000,000（日志不收缩）；
- 测试可设 `1000`/`10000`，让 openraft 在快照后 purge 旧日志；
- purge 的语义仍是“保留快照之后（减去 keep）的日志”。

## 2. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 3. 待验证

- 写入 ~20 万条 → 触发快照 → 小 keep → 重启；
- 三副本 `total_messages` 一致；
- `raft.log` 大小有界；
- 旧 `Purge` 记录的恢复路径。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
