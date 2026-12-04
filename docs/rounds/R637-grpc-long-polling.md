# R637 · gRPC `ReceiveMessage` 真长轮询

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R636 遗留）
> 结果：空队列不再立即回空批次，而是挂起到 `MQ_GRPC_LONG_POLL_MS`（默认 15s）或新消息到达即返回；新增 2 个集成测试。测试 231 → 233。

---

## 1. 问题

R635/R636 让 5.x SDK 收发通过，但 `ReceiveMessage` 在无消息时**立即**返回 `Status OK`：

- 客户端（尤其 PushConsumer）会以极高频率空转重试；
- 与 5.x broker 的 long-polling 语义不符（服务端在 `long_polling_timeout` 内挂起请求）。

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

```rust
let deadline = Instant::now() + Duration::from_millis(grpc_long_poll_ms());
loop {
    let offset = self.store.query_offset(...);      // 每轮重新取位点
    // 扫描 + invisible 过滤 + 写入 invisible 表
    if !delivered.is_empty() || Instant::now() >= deadline { break; }
    tokio::time::sleep(50ms).await;
}
```

- 窗口：`MQ_GRPC_LONG_POLL_MS`（每次调用读取，便于测试），默认 **15000ms**，`0` 表示不挂起；
- 50ms 轮询 store + invisible 表，命中即返回（不额外等待）；
- 超时返回空批次 + `Status OK`（客户端视为无新消息）；
- 客户端取消（RPC deadline / 断连）由 tonic 直接 drop future，无需额外处理。

## 3. 测试（+2，`grpc_messaging.rs`）

| 测试 | 断言 |
|---|---|
| `grpc_receive_long_polls_until_a_message_arrives`（窗口 3000ms） | 先发起 receive，300ms 后另一连接发送消息 → receive **提前**返回 1 条；耗时 ≥250ms 且 <2s，末尾 `Status OK` |
| `grpc_receive_long_poll_times_out_on_empty_queue`（窗口 300ms） | 空队列 receive 耗时 ≥250ms、<2s，0 条消息 + `Status OK` |

测试 harness 默认给 broker 注入 `MQ_GRPC_LONG_POLL_MS=200`，避免既有空队列用例被 15s 拖慢；个别用例显式覆盖。

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 233 passed / 0 failed
```

## 5. 遗留

| 项 | 说明 |
|---|---|
| 轮询而非通知 | 50ms 间隔轮询；后续可用 `Notify`/watch 在 append 时唤醒，降低空转 |
| PushConsumer 语义 | 未验证 push 消费的批量/流控/重试 |
| 服务端窗口与客户端设置 | 固定 15s，未按客户端 Settings 的 `long_polling_timeout` 动态调整 |

## 6. 下一步

- R638：用 append 通知替换 50ms 轮询（`tokio::sync::Notify`），并让窗口来自 telemetry Settings；或补 PushConsumer 冒烟。
