# R638 · 长轮询改用 `Notify` 唤醒（去掉 50ms 空转）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R637 遗留）
> 结果：append 成功时 `notify_waiters()` 唤醒挂起的 `ReceiveMessage`，不再每 50ms 轮询；窗口仍由 `MQ_GRPC_LONG_POLL_MS` 控制。测试保持 233。

---

## 1. 动机

R637 的长轮询用 `sleep(50ms)` 轮询 store：

- 空闲队列每秒 20 次无谓扫描（每个挂起连接）；
- 新消息最多延迟 50ms 才被取走。

## 2. 实现

### 2.1 唤醒源

`BrokerConfig` 新增 `delivery_notify: Arc<tokio::sync::Notify>`，`main.rs` 创建并同时传给：

- `server::serve`（Remoting 路径）：
  - `SEND_MESSAGE` 成功后 `notify_waiters()`；
  - `SEND_BATCH_MESSAGE` 成功后同样唤醒；
  - `CONSUMER_SEND_MSG_BACK` 写 DLQ 后唤醒（重试走延迟调度，不唤醒）；
- `grpc::serve` → `MessagingSvc.delivery_notify`：gRPC `SendMessage` append 成功后唤醒。

### 2.2 等待逻辑

```rust
let notified = self.delivery_notify.notified();
let remaining = deadline.saturating_duration_since(Instant::now());
let _ = tokio::time::timeout(remaining, notified).await;
```

- `notified()` 在扫描**之前**创建，避免 check-then-wait 丢唤醒；
- `timeout` 以剩余窗口为上限，保证 `MQ_GRPC_LONG_POLL_MS` 语义不变；
- 写入发生在 `notified()` 之后 → 立即唤醒；发生在扫描与创建 future 之间 → future 仍会完成（Notify 语义）。

## 3. 测试与回归

现有两个长轮询用例（提前返回 / 超时返回）继续通过；`proxy_e2e` 的 `grpc::serve` 调用补充新参数。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 233 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → 3 发 3 收，SDK_SMOKE_OK（客户端日志 ERROR=0）
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 唤醒粒度 | `notify_waiters` 唤醒所有挂起连接；跨 topic/queue 会有无效唤醒（可接受，扫描很快） |
| 窗口来源 | 仍为固定 env，未按客户端 Settings 的 `long_polling_timeout` 调整 |
| PushConsumer | 未跑 push 消费冒烟 |

## 5. 下一步

- R639：让窗口来自 telemetry Settings（按会话记录 `long_polling_timeout`）；或补 PushConsumer 冒烟与批量消费语义。
