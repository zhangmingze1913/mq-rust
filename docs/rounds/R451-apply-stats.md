# R451 · Raft apply 统计暴露到 `/raft/state`

> 日期：2026-12-02  
> 结果：Broker 记录 apply 批次数、消息数、耗时；`/raft/state` 新增三个字段，供后续 profile 使用。

---

## 1. 变更

`mq_broker::server`：

```text
record_raft_apply(messages, micros)
raft_apply_stats() -> (batches, messages, micros)
```

`main` 的 batch_applier 在 append_batch 前后计时并记录。

Admin：

```json
{
  "apply_batches": 123,
  "apply_messages": 31488,
  "apply_micros": 4567890
}
```

## 2. 用途

- 计算平均每批消息数、每消息 apply 微秒；
- 对比不同批次/优化；
- 不引入日志，不影响热路径。

## 3. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只统计 Raft batch_applier；
- 单条 applier 未计入；
- 原子计数无重置接口，重启归零。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```
