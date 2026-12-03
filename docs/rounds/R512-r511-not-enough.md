# R512 · R511 复验：broker-1 仍只恢复到 27392

> 日期：2026-12-03  
> 结果：`max_in_snapshot_log_to_keep=1_000_000` 的新镜像重启后，broker-1 `total_messages=27392`，broker-2/3 仍为 54272；未被修复。

---

## 1. 复验

写入：

```text
sent=54,272 failed=0
三副本 messages=50000 total_messages=54272 last_applied=213
```

重启后：

```text
broker-1: messages=6120  total_messages=27392 last_applied=214 apply_batches=20
broker-2: messages=50000 total_messages=54272
broker-3: messages=50000 total_messages=54272
```

## 2. 现场

broker-1 `/data`：

```text
raft.log 27MB
raft.snapshot 1.2MB
raft.applied 48B
```

- 日志没有 `disk truncate corrupt` 记录；
- `last_applied=214` 与其它副本一致，但状态机只有 27392 条；
- 说明快照 + 回放只覆盖到 27392，后续日志未被应用。

## 3. 判断

- 单纯提高 `max_in_snapshot_log_to_keep` 不够；
- 可能是 DiskLogStore 的 `Purge` 记录把 entries 提前移除；
- 或 openraft 把快照 last_log_id 当成 214，而状态机快照 total 只有 27392；
- 需要直接检查 raft.log 中的 Purge/Append 记录序列与 `get_log_state`。

## 4. 后续

- 写一个只读解析工具输出 raft.log 记录序列；
- 检查 `apply_record(Purge)` 是否删除了不应删的 entries；
- 重启后若 state machine total < snapshot total，强制从 leader 安装快照。

## 5. 质量门禁

```text
workspace: 140 项通过（代码未变）
```
