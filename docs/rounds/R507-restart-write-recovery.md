# R507 · 重启后写入恢复：broker-1 从 1000 增长到 8680

> 日期：2026-12-03  
> 结果：R506 的 broker-1 `messages=1000` 不代表数据丢失；重启后继续写入，broker-1 applied 7,680 条后 `messages=8680`，broker-2/3 保持 50,000 上限。

---

## 1. 复查

重启后状态：

```text
broker-1: messages=1000
broker-2: messages=50000
broker-3: messages=50000
```

再跑 20s：

```text
sent=7424 failed=256 received=7168
p50=1483ms
```

状态：

```text
broker-1: apply_messages=7680, messages=8680
broker-2: apply_messages=73984, messages=50000
broker-3: apply_messages=73984, messages=50000
```

## 2. 解释

- `MessageSM` 的 `SNAPSHOT_TAIL_MESSAGES=1000`；
- broker-1 从快照恢复，内存只保留尾部 1000；
- broker-2/3 从完整日志回放，保留 50,000；
- broker-1 重启后仍可当选 leader 并应用新日志，写入链路恢复；
- 因此 `messages` 是“当前内存消息数”，不是总写入数。

## 3. 残余风险

- 副本间内存消息数不一致，若依赖 `messages` 做校验会误判；
- 快照安装到 follower 后也会只保留尾部；
- 真正业务数据在 broker store/commitlog，与 `MessageSM` 诊断值不是一回事。

## 4. 后续

- `/raft/state` 增加 `total_messages`（快照 base_count + 当前）；
- 统一重启后内存表示（尾部或全量）；
- 明确快照语义并加测试。

## 5. 质量门禁

```text
workspace: 140 项通过（代码未变）
```
