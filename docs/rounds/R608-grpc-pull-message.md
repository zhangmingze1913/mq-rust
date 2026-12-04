# R608 · 5.x gRPC 数据面：PullMessage

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：新增 `PullMessage`（服务端流、按显式 offset 拉取），与 `ReceiveMessage` 的“消费组 + 不可见窗口”语义互补。MessagingService 覆盖 13/17 → 14/17。测试 198 → 199。

---

## 1. Proto（字段号取自上游 `service.proto`）

```proto
message PullMessageRequest {
  Resource group = 1;
  MessageQueue message_queue = 2;
  int64 offset = 3;
  int32 batch_size = 4;
  FilterExpression filter_expression = 5;
  google.protobuf.Duration long_polling_timeout = 6;
}
message PullMessageResponse {
  oneof content {
    Status status = 1;
    Message message = 2;
    int64 next_offset = 3;
  }
}
rpc PullMessage(PullMessageRequest) returns (stream PullMessageResponse) {}
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

- `PullMessageStream = tokio_stream::Iter<...>`；
- 校验 `group`/`message_queue`（缺失 → 单帧 `Status(BAD_REQUEST)`）；
- 从**请求指定的 offset** 调用 `store.read(topic, queue, offset, batch)`（batch 夹到 `[1,32]`）；
- 每条消息输出一个 `Message` 帧，最后输出一个 `NextOffset` 帧（`store.read` 返回的下一位点）；
- 不做不可见标记、不修改消费位点（位点由客户端 `UpdateOffset` 管理，符合 pull 语义）。

## 3. 测试（+1）

`grpc_pull_message_by_offset`（真实 broker 进程）：
1. 发送 3 条 `pull-0/1/2`；
2. `PullMessage(offset=1, batch=8)` → 两个 `Message` 帧（body 为 `pull-1`/`pull-2`）+ `NextOffset=3`；
3. `PullMessage(offset=3)` → 0 个消息帧，`NextOffset=3`；
4. 缺 message_queue → 单帧 `Status(BAD_REQUEST)`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 199 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 长轮询 | `long_polling_timeout` 未使用（无消息立即返回） |
| 过滤 | `filter_expression` 未生效 |
| 流量限制 | `max_message_bytes` 未在 proto 中定义/使用 |
| 位点校验 | offset 超过 `max_offset` 时按 `read` 行为返回空 + NextOffset |
| 剩余 RPC | `RecallMessage`、`SyncLiteSubscription`（数据面 2 个）与 5 个 Admin RPC |
| 认证 | 未校验签名 |

## 5. 下一步

- R609：`RecallMessage`（延迟消息撤回，依赖 delay 队列）或 `SyncLiteSubscription`（lite 主题，涉及新语义）；也可先补 Admin 剩余 RPC（`QueryTimeSpan`/`PrintThreadStackTrace`/`VerifyMessage`/`DescribeSubscription`/`DeleteSubscription`）以更快接近 Admin 16/16。
