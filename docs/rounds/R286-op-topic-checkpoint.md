# R286 · 从 Op Topic 恢复 checkpoint

> 日期：2026-11-29  
> 结果：启动时不再只依赖 Op WAL，而是从 `RMQ_SYS_TRANS_OP_HALF_TOPIC` 的 CQ 读取 `HALF_MSG_ID`，恢复 `op_done`。

---

## 1. 实现

`BrokerStore::open` 在 CommitLog/CQ 重放完成后：

```text
read(RMQ_SYS_TRANS_OP_HALF_TOPIC)
  -> 解析 properties.HALF_MSG_ID
  -> 插入 op_done
```

- 必须在重放之后执行，否则 Op Topic 还没有内存队列；
- Op WAL 仍保留，用于 `op_count` 审计；
- `due_half` 继续用 `op_done` 过滤。

## 2. 测试

`op_log_records_commit_and_rollback`：

```text
重开后 op_count=2
is_op_done("OP-COMMIT")=true
is_op_done("OP-ROLLBACK")=true
```

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- Op Topic 只读前 100,000 条用于恢复；
- 没有 Op retention/分页；
- 没有 Half 与 Op 的 offset 级 checkpoint（只按 msg_id 集合）；
- 不是完整 RocketMQ 事务恢复模型。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
