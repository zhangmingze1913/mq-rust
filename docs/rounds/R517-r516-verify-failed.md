# R517 · R516 复验失败：broker-1 total 仅 6656

> 日期：2026-12-03  
> 结果：新镜像 + 全新卷，重启前 total=31232；重启后 broker-1 total=6656，broker-2/3 仍 31232。状态锁未解决。

---

## 1. 复验

重启前：

```text
sent=30,976
三副本 messages=31232 total_messages=31232 last_applied=123
```

重启后：

```text
broker-1: messages=1512  total_messages=6656  apply_batches=2  last_applied=124
broker-2: messages=31232 total_messages=31232 last_applied=124
broker-3: messages=31232 total_messages=31232 last_applied=124
```

## 2. 分析

- broker-1 只重放 2 个批次（512 条）；
- 6656 = 6144 + 512，说明它从 total≈6144 的快照继续；
- 但重启前内存 total 是 31232；
- 快照 total 又一次只覆盖早期状态。

## 3. 判断

- R516 的 state_lock 只保证“读取瞬间一致”，不能保证快照发生时 total 已是最终值；
- 真正问题在 **快照 + 日志保留/回放边界**：
  - 快照可能在某次触发时只覆盖 6144；
  - 之后的日志 entries 未被重放，或被 purge/truncate；
- 也可能是 `applied` 文件（124）与快照 last_log_id 不一致，openraft 从错误位置开始。

## 4. 后续

- 对 R517 的 raft.log 运行 `dump_log`，检查 Append/Purge/Truncate 与 snapshot last_log_id；
- 检查 `raft.applied` 内容；
- 若日志完整，问题在 `get_log_state`/回放；
- 若日志被 purge，需禁止 purge 或修正快照覆盖点。

## 5. 质量门禁

```text
workspace: 140 项通过（代码未变）
```
