# R636 · Settings 协议补全 + 消息 CRC32 摘要（5.x 客户端日志清零）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R635 遗留）
> 结果：扩展 `Settings` proto 子集，服务端回包改为**服务端视图**（producer→Publishing 上限 + 指数退避；consumer→Subscription 批次/长轮询），消费消息补 `CRC32` 摘要。官方 5.x SDK 冒烟通过且**客户端日志 0 ERROR**。测试保持 231。

---

## 1. 背景

R635 让 5.x SDK 收发通过，但用“回声客户端 Settings”过渡，遗留：

- 客户端日志 `[Bug] Issued settings not match with the client type`（回声无 `publishing`/`subscription`）；
- `ReceiveMessage` 消息 `body_digest=None` → 客户端每条打 `Unsupported message body digest algorithm`。

## 2. Proto 补全（`crates/mq-broker/proto/messaging_min.proto`）

按上游 `apache/rocketmq-apis` 的 `definition.proto` 字段号补：

| 消息 | 字段 |
|---|---|
| `Settings` | `access_point=2`、`backoff_policy=3`、`oneof pub_sub{ publishing=5, subscription=6 }`、`user_agent=7`、`metric=8`、`client_properties=9` |
| `Publishing` | `topics=1`、`max_body_size=2`、`validate_message_type=3` |
| `Subscription` | `group=1`、`subscriptions=2`、`fifo=3`、`receive_batch_size=4`、`long_polling_timeout=5`、lite 字段 6/7 |
| `RetryPolicy` | `max_attempts=1`、`oneof strategy{ exponential_backoff=2, customized_backoff=3 }` |
| 其他 | `ExponentialBackoff`、`CustomizedBackoff`、`Metric`、`UA`、`Language`、`SubscriptionEntry` |

> 字段号直接对照上游 `definition.proto`，避免与 5.x SDK 的 wire 语义错位。

## 3. 服务端回包改为“服务端视图”（`grpc.rs::server_settings`）

- **Producer**：`Publishing { topics: <客户端上报的 topics>, max_body_size: 4 MiB, validate_message_type: false }`；
- **Push/Simple Consumer**：`Subscription { group, fifo=false, receive_batch_size=32, long_polling_timeout=15s }`；
- 统一附带 `backoff_policy = ExponentialBackoff{ initial=1s, max=10s, multiplier=2.0, max_attempts=3 }`。

`backoff_policy` 是必须的：客户端 `RetryPolicy.fromProtobuf` 对空策略会抛
`IllegalArgumentException: strategy must be exponential backoff`，导致 telemetry 会话异常、路由刷新被取消（本轮一度复现）。

## 4. 消息摘要：CRC32

`message_to_proto` 为每条消息计算 `CRC32`（与 Java `Long.toHexString(...).toUpperCase()` 一致的**大写无补零**格式），写入 `system_properties.body_digest`。客户端据此校验 body（`corrupted=false`），日志不再报 digest 错误。

## 5. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 231 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → SENT ×3、RECEIVED 3、SDK_SMOKE_OK
客户端日志（清空后重跑）：ERROR=0，[Bug]=0，unrecognized=0
```

## 6. 遗留

| 项 | 说明 |
|---|---|
| 长轮询 | 空批次立即回 `Status OK`，未做真正的 15s 挂起 |
| 消费语义 | push/lite/FIFO/重试等未覆盖 |
| 服务端 Settings 范围 | `metric`/`client_properties` 暂不回传（客户端不依赖） |

## 7. 下一步

- R637：`ReceiveMessage` 真长轮询（挂起到 `long_polling_timeout` 或有新消息），并把 `scripts/sdk-smoke.sh all` 加入发版检查。
