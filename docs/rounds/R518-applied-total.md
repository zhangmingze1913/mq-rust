# R518 · raft.applied 持久化 total_messages

> 日期：2026-12-03  
> 结果：`raft.applied` 从 `Option<LogId>` 改为 `{applied,total}`；启动时 `total_hint = max(snapshot.total, applied.total)`，避免 applied 已到 124 而快照 total 仍 6144。

---

## 1. 现场

R517：

```text
raft.log: Append 0..124，无 Purge
raft.snapshot: applied.index=124, total_messages=6144
raft.applied: {"leader_id":{"term":1,"node_id":1},"index":124}
```

- 日志完整；
- applied 文件说已应用到 124；
- 快照 total 只有 6144；
- 结果是重启只补 2 个批次 → total=6656。

## 2. 根因

`raft.applied` 只记录 `LogId`，不记录当时的 total。恢复时：

- openraft 信任 applied=124，不再重放 1..124；
- 快照 total 6144 成为唯一累计值；
- 内存中 31232 条无法恢复（除非重放日志，但 applied 阻止）。

## 3. 变更

```rust
struct AppliedFile { applied: Option<LogId>, total: usize }
```

- `persist_applied` 写 `{applied,total}`；
- 启动解析：
  - 新格式取 applied+total；
  - 旧格式（直接 `Option<LogId>`）兼容，total=0；
- `total_hint = max(snapshot.total_messages, applied.total)`。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- `persist_applied` 有 500ms 节流，total 可能略滞后；
- 仍不能补回内存 tail，只保证累计计数正确；
- 真正数据在 commitlog，诊断值不应被当作业务数据。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
