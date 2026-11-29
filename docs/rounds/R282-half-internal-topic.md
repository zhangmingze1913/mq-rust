# R282 · Half 消息写入内部 Topic

> 日期：2026-11-29  
> 结果：`prepare_half` 把 Half 消息写入 `RMQ_SYS_TRANS_HALF_TOPIC` 的普通 CommitLog/CQ；原 Topic 不可见；commit 后再写原 Topic。

---

## 1. 实现

- `prepare_half`：
  1. 写 Half WAL；
  2. 复制消息，Topic 替换为 `mq_txn::HALF_TOPIC`，queue/offset 归零；
  3. 通过 `append_internal` 写入普通 CommitLog + CQ；
  4. 原消息保存在 `half` 内存/WAL，原 Topic 此时无消息。
- `commit_half`：
  - 移除 HalfEntry，写 Op 记录；
  - 把原消息重新 `append` 到原 Topic，生成可见 CQ/索引。
- 系统 Topic（`RMQ_SYS_`）不再写入 IndexFile。

## 2. 测试

新增 `half_message_is_written_to_internal_topic_and_committed_to_original`：

```text
prepare_half -> RMQ_SYS_TRANS_HALF_TOPIC 1 条；orders 0 条
commit       -> orders 1 条；op_count 1
```

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- Half 消息没有保存原 Topic/Queue 到属性（原信息在 HalfEntry/WAL 中），不完全等价于 RocketMQ 的“改 Topic + 属性记录原地址”；
- 没有 Op Topic 的 ConsumeQueue 语义（Op 是独立 WAL，不是普通 Topic）；
- 没有 check-back 与 Op checkpoint 的对比；
- 没有 commit 失败后的恢复重建索引测试。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
