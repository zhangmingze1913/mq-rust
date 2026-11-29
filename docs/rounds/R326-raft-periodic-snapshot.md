# R326 · Raft 周期快照与日志清理

> 日期：2026-11-30  
> 结果：leader 每 30s 触发一次 snapshot，让 openraft 按 `max_in_snapshot_log_to_keep` 清理 `raft.log`；600s 后 `/data` 中 `raft.log` 曾达 423MB。

---

## 1. 问题

600s 压测后 broker `/data`：

```text
raft.log   423 MB
commitlog  328 MB
data total 826 MB
```

`raft.log` 持续增长，怀疑是 600s 断崖退化的原因之一。

## 2. 变更

在 `MessageRaft::start_with_sm` 中：

```text
每 30s:
  if raft.is_leader():
    raft.trigger().snapshot().await
```

- 快照后 openraft 按 `max_in_snapshot_log_to_keep=1000`、`snapshot_policy` 清理日志；
- 保留 `snapshot_now()` 手动触发接口。

## 3. 验证

```text
mq-raft: 8 项通过
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 每 30s 快照可能带来 CPU/IO 峰值；
- 仅 leader 触发；
- 未复测 600s，未确认日志实际大小。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```
