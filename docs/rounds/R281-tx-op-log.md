# R281 · 事务 Op 记录与内部 Topic 常量

> 日期：2026-11-29  
> 结果：新增 `RMQ_SYS_TRANS_HALF_TOPIC` / `RMQ_SYS_TRANS_OP_HALF_TOPIC` 常量；commit/rollback 追加持久化 Op 记录，重启后可查询。

---

## 1. 实现

- `mq-txn` 新增：
  - `HALF_TOPIC = "RMQ_SYS_TRANS_HALF_TOPIC"`；
  - `OP_TOPIC = "RMQ_SYS_TRANS_OP_HALF_TOPIC"`；
- `BrokerStore` 新增 `op_log`（`store/op_half`）；
- `persist_half_event`：
  - Half 状态非 `prepared` 时，追加 `OpEvent { msg_id, state, created_at_ms, half_topic }`；
  - Op 日志 append + sync；
- `op_count()` 扫描 Op 日志，用于验证/运维；
- commit/rollback/expire 都会经过 `persist_half_event`，因此都有 Op 记录。

## 2. 测试

新增 `op_log_records_commit_and_rollback`：

```text
prepare OP-COMMIT -> commit
prepare OP-ROLLBACK -> rollback
op_count = 2
重开 store 后 op_count = 2
```

```text
workspace: 101 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍使用自研 Half WAL + TC，不是 RocketMQ 的“Half 消息写入普通 CommitLog 的 internal topic + Op Topic 再索引”；
- 没有在 Broker 管理接口暴露 Op 查询；
- 没有实现 Op 与 Half 的 checkpoint 对比；
- 这是行为/持久化补充，不能宣称事务存储架构兼容。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（101 项）
```
