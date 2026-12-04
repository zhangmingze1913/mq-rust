# R639 · 长轮询窗口与 Settings 对齐 + PushConsumer 冒烟通过

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R638 遗留）
> 结果：`Subscription.long_polling_timeout` 改为**与 broker 实际挂起窗口一致**（`MQ_GRPC_LONG_POLL_MS`）；官方 5.x **PushConsumer** 冒烟 3 发 3 收通过。测试保持 233。

---

## 1. 窗口对齐

此前 broker 对客户端广告 `long_polling_timeout=15s`，但实际挂起窗口来自 `MQ_GRPC_LONG_POLL_MS`（测试里是 200ms/300ms），两边可能不一致：

- 客户端按 Settings 的 15s 设置 gRPC deadline；
- broker 若提前返回（更短窗口），只是多一次空轮询，不致命；
- 若 broker 窗口更长（配置更大），客户端会先超时。

现在 `server_settings` 用同一个 `grpc_long_poll_ms()` 生成 `Subscription.long_polling_timeout`（至少 1s）：

```rust
long_polling_timeout: Some(Duration {
    seconds: (grpc_long_poll_ms() / 1000).max(1) as i64,
    nanos: 0,
}),
```

测试强化：telemetry 测试新增 **SimpleConsumer** 会话，断言回包含
`receive_batch_size=32` 与非零 `long_polling_timeout`。

## 2. PushConsumer 冒烟（`tools/sdk-smoke/src/main/java/dev/mqrust/PushSmoke.java`）

- 官方 `PushConsumer` + `MessageListener`（`ConsumeResult.SUCCESS` 自动 ack）；
- 生产者发 3 条 → 监听器收 3 条 → `PUSH_SMOKE_OK`；
- `run-smoke.sh` 现在依次跑 `Smoke`（SimpleConsumer）与 `PushSmoke`（PushConsumer），共用同一 TLS broker。

实际输出：

```text
SENT ... ×3
RECEIVED 3 [sdk-body-0, sdk-body-1, sdk-body-2]
SDK_SMOKE_OK
PUSH_SENT ... ×3
PUSH_RECEIVED push-body-1 / push-body-0 / push-body-2
PUSH_SMOKE_OK
客户端日志 ERROR=0
```

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 233 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → SimpleConsumer 3/3 + PushConsumer 3/3
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 批量/流控 | PushConsumer 仅验证基本收/ack；批量大小、并发、重试未覆盖 |
| 窗口动态性 | 窗口为进程级 env，未按每个连接的 Settings 独立设置 |
| 消费语义 | FIFO/lite/事务消息未验证 |

## 5. 下一步

- R640：PushConsumer 批量与失败重试（`ConsumeResult.FAILURE` → 重投）验证；或补 FIFO 消费冒烟。
