# R640 · 投递次数跟踪 + PushConsumer 失败重投冒烟通过

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R639 遗留）
> 结果：`delivery_attempt` 随重投递增并被 ack 清理；官方 5.x PushConsumer **FAILURE → 重投 → SUCCESS** 冒烟通过（每条消息恰好 2 次投递）。测试 233 → 234。

---

## 1. 投递次数语义

5.x 客户端用 `SystemProperties.delivery_attempt` 判断是否该进 DLQ/继续重试。之前我们恒为 `reconsume_times.max(1)`，重投时仍是 1；客户端因此无法感知重试次数。

实现（`crates/mq-broker/src/grpc.rs`）：

- `MessagingSvc` 增加 `delivery_attempts: HashMap<(group, topic, queueId, offset), i32>`；
- `receive_message` 交付每条消息时 `entry += 1` 并写入 `delivery_attempt`；
- `ack_message` 成功后移除该条计数（避免内存增长）；
- `ChangeInvisibleDuration` 仍按请求时长更新可见时间（客户端 FAILURE 时会调它让消息尽快重投）。

## 2. Rust 集成测试（+1）

`grpc_delivery_attempt_grows_after_invisible_duration_change`：

1. 发送 1 条 → 收到时 `delivery_attempt == 1`；
2. `ChangeInvisibleDuration(0ms)` → 再次收到，`delivery_attempt == 2`；
3. ack 后再次 receive → 0 条（不重投）。

## 3. 官方 SDK 重投冒烟（`PushRetrySmoke.java`）

- 监听器第 1 次收到每条消息返回 `ConsumeResult.FAILURE`，第 2 次返回 `SUCCESS`；
- 断言每条消息恰好在第 2 次投递后被消费。

实测：

```text
PUSH_RETRY_SENT retry-body-0/1/2
PUSH_RETRY_ATTEMPT retry-body-1 attempt=1
PUSH_RETRY_ATTEMPT retry-body-0 attempt=1
PUSH_RETRY_ATTEMPT retry-body-2 attempt=1
PUSH_RETRY_ATTEMPT retry-body-1 attempt=2
PUSH_RETRY_ATTEMPT retry-body-0 attempt=2
PUSH_RETRY_ATTEMPT retry-body-2 attempt=2
PUSH_RETRY_SMOKE_OK attempts={retry-body-1=2, retry-body-0=2, retry-body-2=2}
```

`run-smoke.sh` 现在依次跑 SimpleConsumer / PushConsumer / PushRetry 三个客户端，共用同一 TLS broker。

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 234 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → Simple 3/3 + Push 3/3 + PushRetry 3×2 次，客户端日志 ERROR=0
```

## 5. 遗留

| 项 | 说明 |
|---|---|
| 重投退避 | 客户端按 Settings 的指数退避调用 `ChangeInvisibleDuration`；broker 侧未独立实现退避阶梯 |
| DLQ | `delivery_attempt` 达上限后由客户端发 `ForwardMessageToDeadLetterQueue`，本轮未覆盖 |
| 计数持久化 | `delivery_attempts` 仅内存，broker 重启后归零 |

## 6. 下一步

- R641：验证 `ForwardMessageToDeadLetterQueue`（客户端 maxAttempts 耗尽 → DLQ）与 broker 侧计数持久化；或把三个 5.x 冒烟接入发版脚本。
