# R598 · 5.x gRPC：Telemetry 与 NotifyClientTermination

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：补齐 5.x 客户端的**会话建立**（`Telemetry` 双向流的首个 Settings 确认）与**优雅退出**（`NotifyClientTermination`）。测试 188 → 189。

---

## 1. Proto 子集扩展（字段号与上游一致）

```proto
message Settings {                 // 仅本服务用到的子集，未列字段被忽略
  optional ClientType client_type = 1;
  optional google.protobuf.Duration request_timeout = 4;
}
message TelemetryCommand {
  optional Status status = 1;
  oneof command { Settings settings = 2; }
}
message NotifyClientTerminationRequest  { optional Resource group = 1; }
message NotifyClientTerminationResponse { Status status = 1; }
```

服务新增：

```proto
rpc Telemetry(stream TelemetryCommand) returns (stream TelemetryCommand) {}
rpc NotifyClientTermination(NotifyClientTerminationRequest)
    returns (NotifyClientTerminationResponse) {}
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

- `TelemetryStream = tokio_stream::Iter<...>`（与 `ReceiveMessageStream` 同构）。
- `telemetry(request: Streaming<TelemetryCommand>)`：
  1. 读取客户端第一条命令（5.x 客户端启动时首条即 `Settings`）；
  2. `settings.client_type == CLIENT_TYPE_UNSPECIFIED` → 回 `BadRequest("client_type is required in settings")`；
  3. 无 `command` → `BadRequest("telemetry command is required")`；
  4. 其余情况回单帧 `TelemetryCommand { status: OK }`，客户端据此认为会话已建立。
- `notify_client_termination`：group 可选（producer 无 group），始终回 `OK`，让客户端可干净退出。

## 3. 测试（+1）

`grpc_telemetry_and_client_termination`（真实 broker 进程）：
1. `Telemetry` 发送 `Settings(client_type=PRODUCER)` → 收到一帧 `Status.OK`；
2. `Telemetry` 发送 `Settings(client_type=UNSPECIFIED)` → 收到 `BAD_REQUEST`；
3. `NotifyClientTermination(group=telemetry-group)` → `Status.OK`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 189 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| Settings 其余字段 | `access_point`/`backoff_policy`/`publishing`/`subscription`/`user_agent`/`metric` 未定义，不解析 |
| 服务端下发命令 | `PrintThreadStackTrace`/`VerifyMessage`/`RecoverOrphanedTransaction` 等未实现 |
| 会话状态 | 不记录 client id/groups，`Telemetry` 无后续帧、无保活计时 |
| 终止语义 | 只回 OK，未注销消费者/路由/offset 清理 |
| 认证 | 5.x 签名头仍未校验 |
| 其余 RPC | `EndTransaction`、`ForwardMessageToDeadLetterQueue`、gRPC Admin 服务 |

## 5. 下一步

- R599：`EndTransaction`（5.x 事务入口，接到现有 `mq-txn` 半消息机制）或 `ForwardMessageToDeadLetterQueue`；也可开始 **gRPC Admin 服务**（上游 `apache.rocketmq.v2.Admin`）。
