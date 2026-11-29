# R283 · Op Topic 写入普通 CommitLog/CQ

> 日期：2026-11-29  
> 结果：commit/rollback 除写 Op WAL 外，还写 `RMQ_SYS_TRANS_OP_HALF_TOPIC` 的普通 CommitLog/CQ；消息对用户不可见。

---

## 1. 实现

`persist_half_event` 在状态非 `prepared` 时：

1. 追加 Op WAL（`store/op_half`）用于审计/计数；
2. 构造 Op 消息：
   - topic = `RMQ_SYS_TRANS_OP_HALF_TOPIC`；
   - body = `<half_msg_id>:<state>`；
   - properties = `HALF_MSG_ID` / `HALF_STATE`；
3. 通过 `append_internal` 写入普通 CommitLog + CQ。

新增 `op_topic_count()` 通过 `read(OP_TOPIC,...)` 统计 Op 消息数。

## 2. 测试

`op_log_records_commit_and_rollback` 增加：

```text
op_count       = 2
op_topic_count = 2
```

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
docs consistency: OK
```

## 3. 边界

- Op Topic 消息尚未用于 check-back 的 Half/Op 对比，只是持久化表示；
- Half 消息属性仍未记录原 Topic/Queue；
- Op Topic 目前只写不清理，长期运行需要 retention；
- 仍不是 RocketMQ 的完整事务存储架构。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
