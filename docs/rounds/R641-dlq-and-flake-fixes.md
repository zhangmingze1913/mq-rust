# R641 · DLQ 转发（RPC 级验证）+ 可见性唤醒 + 测试 harness 启动标记

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R640 遗留）
> 结果：`ForwardMessageToDeadLetterQueue` 端到端验证通过（消息落到 `%DLQ%group` 且保留 `REAL_*`）；重投延迟恢复为 Settings 的指数退避；测试 harness 用启动日志标记消除端口竞争。测试 234 → 235。

---

## 1. DLQ 转发（RPC 级）

新增 `grpc_forward_message_to_dlq_stores_it_in_dlq_topic`：

1. 发送 1 条 → 收到并取 receipt handle；
2. `ForwardMessageToDeadLetterQueue(group, topic, receipt, delivery_attempt=3, max=3)` → `OK`；
3. ack 原消息；
4. 以同一 group 消费 `%DLQ%{group}` → 收到同 body，`REAL_TOPIC` 属性保留。

## 2. 重投延迟恢复为 Settings 退避

R640 之后发现重投每 **15s** 才发生一次：失败消息通过 `ChangeInvisibleDuration` 变为可见时**没有唤醒**挂起的长轮询，receive 只能等满窗口（15s）再重扫。修复：

- `ChangeInvisibleDuration` 更新可见时间后：
  - 已到期 → 立即 `notify_waiters()`；
  - 未来到期（≤300s）→ 派生定时任务在到期时 `notify_waiters()`。

实测重投间隔恢复为 1s → 2s → 4s → 8s → 10s（Settings 指数退避）。

## 3. 测试 harness：以启动日志为准

多个全量跑偶发失败（`grpc_forward_to_dead_letter_queue`、`config_file_slave_read_enable` 等）根因是**临时端口竞争**：等待循环连上端口时，可能连到并行测试的 broker。修复：

- broker 在 gRPC 监听成功后打印 `grpc messaging server listening`；
- `grpc_messaging` 与 `config_file` 的 spawn 助手改为**先等日志出现启动标记**再连接，并检测子进程提前退出后换端口重试；
- （上一轮的补充）显式配置的 gRPC 监听绑定失败现在会 `exit(1)`，避免留下半可用 broker。

## 4. SDK 级 DLQ 现状

`PushDlqSmoke`（并发 PushConsumer 一直 FAILURE）验证发现：5.x **并发消费**路径的失败只做 `ChangeInvisibleDuration`，不会主动转发 DLQ；DLQ 转发在客户端仅用于 **FIFO** 消费（`eraseFifoMessage`）或由 broker 策略决定。默认 `run-smoke.sh` 暂不包含该客户端，待 FIFO 订阅（`Subscription.fifo=true`）支持后再启用。

## 5. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 235 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → Simple 3/3 + Push 3/3 + PushRetry 3×2，客户端日志 ERROR=0
```

## 6. 遗留

| 项 | 说明 |
|---|---|
| FIFO 消费 | 服务端 Settings 固定 `fifo=false`，未按消费者类型/组区分，FIFO DLQ 未打通 |
| 计数持久化 | `delivery_attempts` 仍为内存 |
| 并发 DLQ 策略 | 未实现 broker 侧“超过最大投递次数自动进 DLQ” |

## 7. 下一步

- R642：按订阅组提供 FIFO 设置（或按 group 配置），打通 FIFO 消费与客户端 DLQ 转发；或把 broker 侧自动 DLQ 策略做成可配置。
