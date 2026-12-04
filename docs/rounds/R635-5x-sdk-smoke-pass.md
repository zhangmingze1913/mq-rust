# R635 · 5.x 官方 Java SDK 冒烟通过（Telemetry Settings 回声 + Receive 状态帧）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18（R630 遗留）
> 结果：官方 `rocketmq-client-java:5.2.2` 生产者发 3 条、SimpleConsumer 收 3 条并 ack 全部成功：`SENT ×3 → RECEIVED 3 [sdk-body-0..2] → SDK_SMOKE_OK`。两处协议缺口已修。测试 230 → 231。

---

## 1. 定位（终于拿到客户端日志）

SDK 用 shaded logback，默认写到 `${user.home}/logs/rocketmq/rocketmq-client.log`（之前只找 `rocketmqlogs` 目录所以漏了）。日志给出两条关键信息：

```text
WARN ClientSessionImpl - Receive unrecognized command from remote, ..., command=status { code: OK }
ERROR ClientImpl - Failed to fetch topic route, ..., topic=sdk-smoke-topic
java.util.concurrent.CancellationException: Task was cancelled  (TimeoutFuture)
```

配合 SDK 源码（`rocketmq-client-java-5.2.2-sources.jar`）确认因果链：

1. `ClientImpl.onTopicRouteDataFetched` 对路由里新出现的 broker endpoint 调 `clientSession.syncSettings()`；
2. `ClientSessionImpl.settingsInitFuture` **只在收到服务端 Settings 命令时** 才 set（`onNext` 的 `case SETTINGS`）；
3. 我们之前回的是 `TelemetryCommand{status: OK}` → 客户端不识别 → `settingsInitFuture` 超时（`SETTINGS_INITIALIZATION_TIMEOUT(3s) + requestTimeout(10s)` ≈ 14s）→ route future 被取消 → send 报 `CancellationException`。

## 2. 修复 1：Telemetry 回 Settings（`crates/mq-broker/src/grpc.rs`）

收到客户端 `Settings` 时，回包改成：

```rust
TelemetryCommand {
    status: Some(status_ok()),
    command: Some(Command::Settings(settings)),   // 回声 client_type
}
```

（`client_type` 缺失仍回 `BAD_REQUEST` 状态帧。）

修复后：`settingsInitFuture` 立即完成 → 路由缓存成功 → `SendMessage` 真正到达 broker → 3 条发送成功。

## 3. 修复 2：ReceiveMessage 以 Status 帧结尾（`crates/mq-broker/src/grpc.rs`）

客户端 `ConsumerImpl.receiveMessage` 把流里最后一个 `Status` 作为结果状态；没有 Status 帧时：

```text
InternalErrorException: [response-code=50001] status was not set by server
```

现在无论是否取到消息，都追加一个 `Status OK` 帧结尾（空批次原本已有，消息批次补上）。

## 4. 通过输出

```text
STAGE producer-build
SENT 0100155D82533BB5CE0B24BFD300000000
SENT 0100155D82533BB5CE0B24BFD400000001
SENT 0100155D82533BB5CE0B24BFD400000002
STAGE consumer-build
RECEIVED 3 [sdk-body-0, sdk-body-1, sdk-body-2]
SDK_SMOKE_OK
SMOKE_EXIT=0
```

## 5. 测试

- 既有 `grpc_telemetry_and_client_termination` 断言回声 Settings 的 `client_type`；
- 新增 `grpc_receive_always_ends_with_status`：空队列 receive 必须以 `Status OK` 结尾。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 231 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → 5.x 3 发 3 收，SDK_SMOKE_OK
```

## 6. 已知遗留

| 项 | 说明 |
|---|---|
| Settings 字段裁剪 | vendored `Settings` 仅保留 `client_type`/`request_timeout`，回声会丢 `publishing`/`backoff_policy`/`metric`，客户端会打 `[Bug] Issued settings not match with the client type` 日志但功能正常；建议下一步扩展 proto 子集 |
| 空批次长轮询 | 空队列立即回 `Status OK`，不做真长轮询（客户端会快速轮询） |
| 消费语义 | 只验证 SimpleConsumer 收/ack；push/lite/重试未覆盖 |

## 7. 下一步

- R636：扩展 `Settings` proto 子集（`publishing`/`subscription`/`backoff_policy`/`metric`），消除客户端 `[Bug]` 日志；或把 `scripts/sdk-smoke.sh all` 接入回归并更新 G18 为完成。
