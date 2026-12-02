# R506 · bincode 修复后重启：不再 panic，但 broker-1 只恢复 1000

> 日期：2026-12-03  
> 结果：全新命名卷写入 66,304 条后重启，三副本不再 skip/panic；broker-2/3 保留 50,000，broker-1 只恢复 1,000，且成为 leader 后未追平。

---

## 1. 修复前对比

R504：

```text
disk skip record 49 条
panic: openraft replication_handler: no data to send
broker-1 Exited(139)
```

R505 后：

```text
无 skip
无 panic
三 broker 均 Up
```

## 2. 重启后状态

写入：`sent=65,536 failed=768`，三副本 `messages=50,000`（状态机上限）。

重启后：

```text
broker-1: messages=1000  leader=1
broker-2: messages=50000 leader=1
broker-3: messages=50000 leader=1
```

- broker-1 只恢复 1000，像是最新快照；
- 它仍被选为 leader，但本地日志/状态机落后；
- 没有 apply，未从 follower 追平。

## 3. 判断

- bincode 根因已修：记录可读、不再 skip/panic；
- 新问题：**快照 + 日志回放边界**。broker-1 加载到 1000 后，日志段可能从更后开始，或 `get_log_state` 与 entries 不一致，导致只应用快照；
- 选主没有阻止落后节点成为 leader，需检查 vote/committed 持久化。

## 4. 后续

- 单 broker 最小复现：写 N 条、重启、看 `messages` 与日志；
- 检查 `get_log_state` / `try_get_log_entries` 与 snapshot 的衔接；
- 重启后强制从 leader 同步（learner 重入）或等待追平；
- 验证 vote/committed 是否持久化。

## 5. 质量门禁

```text
workspace: 140 项通过（代码未变）
```
