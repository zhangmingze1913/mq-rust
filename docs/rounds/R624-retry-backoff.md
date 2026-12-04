# R624 · 重试退避：`delayLevel = 3 + reconsumeTimes`（P1）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G12（R623 复核确定的 P1）
> 结果：`CONSUMER_SEND_MSG_BACK` 的非 DLQ 重试不再立即入库，改为按 `3 + reconsumeTimes` 延迟调度；DLQ 仍立即写入。测试 222 → 224。

---

## 1. 上游语义（4.9.8）

- 消费失败 `CONSUMER_SEND_MSG_BACK` → broker 计算 `reconsumeTimes`；
- 未超过 `maxReconsumeTimes`：写入 `%RETRY%group`，延迟级别 `delayLevel = 3 + reconsumeTimes`（即 10s、30s、1m…）；
- 超过上限：立即写入 `%DLQ%group`；
- 延迟通过 `SCHEDULE_TOPIC_XXXX` 实现（G13 仍未对齐，本轮复用既有 `schedule_delay`）。

## 2. 实现（`crates/mq-broker/src/server.rs`）

```rust
fn retry_delay_ms(next_retry: i32) -> i64 {
    // MQ_RETRY_DELAY_MS 覆盖（测试/运维调参）；默认查 4.9.8 延迟表
    ...
    delay_level_ms(3 + next_retry.clamp(0, 15)).unwrap_or(0)
}
```

- `CONSUMER_SEND_MSG_BACK` 分支：
  - `is_dlq`：`store.append(retry)`（立即，保持与 4.9.8 一致）；
  - 否则：`store.schedule_delay(retry, now + retry_delay_ms(next_retry))`，日志新增 `delay_ms` 字段；
- 既有的 200ms 延迟循环把到期消息 append 回 `%RETRY%`，消费端随后可见；
- 延迟事件写入 `<store>/delay` 段，重启时由 `store` 打开流程回放（`scheduled/delivered/recalled`），因此**重试计划可跨重启**。

## 3. 测试（+2，`tests/retry_backoff.rs`）

`MQ_RETRY_DELAY_MS=300`（避免测试等待 10s，默认表仍为 4.9.8 语义）：

1. `retry_is_delayed_before_redelivery`：
   - 发送消息 → `CONSUMER_SEND_MSG_BACK(maxReconsumeTimes=16)`；
   - 立即 `PULL %RETRY%retry-group` → 非 SUCCESS 且 **0 条**；
   - 轮询 ≤5s → 消息出现（1 条）。
2. `exhausted_retry_goes_to_dlq_immediately`：
   - `maxReconsumeTimes=0` → `next_retry=1>0` → 立即进 `%DLQ%`；
   - 轮询 ≤5s → `%DLQ%dlq-group` 1 条。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 224 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `SCHEDULE_TOPIC_XXXX` | 仍用 `store.schedule_delay`，延时消息在管理面不可见（G13） |
| 重试计数重置 | 成功消费后未清理 `retry_counts`（4.9.8 也不显式清理，但长期运行需评估） |
| 退避上限 | level clamp 到 18（2h），与 4.9.8 表一致；`config` 不可调 |
| gRPC | 5.x `ForwardMessageToDeadLetterQueue` 的投递次数策略未与此联动 |

## 5. 下一步

- R625（P1）：真实 `LOCK_BATCH_MQ` 锁表（按 group+topic+queue 占用，冲突返回空 `lockOKMQSet`，UNLOCK 释放），加双连接竞争测试。
