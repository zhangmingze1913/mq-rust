# R284 · Op/Half checkpoint 基础

> 日期：2026-11-29  
> 结果：Op 记录加载为 `op_done` 集合；`due_half` 跳过已有 Op 的 Half，避免已 commit/rollback 的消息被重复回查。

---

## 1. 实现

- `BrokerStore` 新增 `op_done: HashSet<msg_id>`；
- 启动时扫描 `store/op_half`，把 OpEvent 的 `msg_id` 装入 `op_done`；
- `persist_half_event` 在 commit/rollback 时插入 `op_done`；
- `due_half` 过滤 `op_done`，只对未确定事务发起 check-back；
- 新增 `is_op_done(msg_id)` 查询。

## 2. 测试

`half_message_is_written_to_internal_topic_and_committed_to_original` 增加：

```text
commit 后 is_op_done("HALF-TOPIC-1") == true
```

`op_log_records_commit_and_rollback` 继续验证：

```text
op_count = 2
op_topic_count = 2
重开后 op_count = 2
```

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- checkpoint 是内存集合 + 启动扫描 WAL，不是 RocketMQ 的 Op ConsumeQueue 对比；
- commit 先移除 HalfEntry 再写 Op，崩溃窗口仍存在；
- `op_done` 没有持久化 checkpoint 文件，启动会扫全部 Op；
- 未做 Op Topic 的 retention。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
