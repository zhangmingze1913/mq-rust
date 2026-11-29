# R324 · Raft 已应用消息有界化

> 日期：2026-11-30  
> 结果：`MessageSM` 只保留最近 50,000 条已应用消息；更早记录由 Broker CommitLog 持久化，避免长期压测内存无界增长。

---

## 1. 变更

```text
MAX_TRACKED_MESSAGES = 50_000
```

- `apply` 的 Batch/Single 分支写入后调用 `trim_tracked_messages`；
- 超过上限时 `drain(..len-max)`，保留尾部；
- 快照仍只取 `SNAPSHOT_TAIL_MESSAGES=1000`。

## 2. 依据

- Broker 的 CommitLog 是消息持久化真源；
- `MessageSM.messages` 只用于快照尾部/诊断；
- 250k/600s 压测会使该 Vec 持续增长。

## 3. 测试

新增 `tracked_messages_are_bounded`：

```text
插入 MAX+10 条
-> trim 后长度 MAX
-> 首条为 m10
```

```text
mq-raft: 8 项通过
workspace: 115 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未复测 300s；
- 快照全量模式仍可能很大；
- 只限制内存尾，不清理 Raft 日志段。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（115 项）
```
