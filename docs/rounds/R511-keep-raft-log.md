# R511 · 重启回放缺口：保留 Raft 日志

> 日期：2026-12-03  
> 结果：`total_messages` 实测暴露 broker-1 重启后为 17536，而 follower 为 38272；提高 `max_in_snapshot_log_to_keep` 到 1,000,000，避免快照后日志被过早 purge。

---

## 1. 实测

重启前三副本：

```text
messages=38272 total_messages=38272 last_applied=152
```

重启后：

```text
broker-1: messages=1000  total_messages=17536
broker-2: messages=38272 total_messages=38272
broker-3: messages=38272 total_messages=38272
```

broker-1 的 `total_messages=17536` 说明它只恢复到某个旧快照，**没有回放 17537–38272 的日志**。

## 2. 判断

- 快照文件停在 17536；
- 但 openraft 可能已把日志 purge 到 38272 之后；
- 重启时缺少 17537–38272 的 entries，无法追平；
- 根因在 `max_in_snapshot_log_to_keep = 1000` 与快照落盘的时序。

## 3. 变更

```rust
max_in_snapshot_log_to_keep: 1000 -> 1_000_000
```

先保留全部日志，确保重启可从快照后回放；代价是日志增长，后续再做安全 purge。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 重建镜像 + 持久卷重启，确认 broker-1 total_messages 追平 38272；
- 日志增长与磁盘占用；
- 再设计“快照落盘成功后才 purge”的策略。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
