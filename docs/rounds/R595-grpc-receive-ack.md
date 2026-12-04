# R595 · 5.x gRPC 消费链路：ReceiveMessage + AckMessage

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：`MessagingService` 增加**服务端流** `ReceiveMessage` 与 `AckMessage`，用 receipt handle 承载位点、ack 推进消费位点；gRPC 发送→接收→确认的最小消费闭环可用。测试 185 → 186。

---

## 1. 实现

### 1.1 Proto 子集扩展（`crates/mq-broker/proto/messaging_min.proto`）

按上游字段号补充：`MessageQueue{topic=1,id=2}`、`FilterType`、`FilterExpression{type=1,expression=2}`、`ReceiveMessageRequest{group=1,message_queue=2,filter_expression=3,batch_size=4,invisible_duration=5,auto_renew=6}`、`ReceiveMessageResponse{oneof content: status=1/message=2/delivery_timestamp=3}`、`AckMessageEntry{message_id=1,receipt_handle=2}`、`AckMessageRequest{group=1,topic=2,entries=3}`、`AckMessageResultEntry{message_id=1,receipt_handle=2,status=3}`、`AckMessageResponse{status=1,entries=2}`；服务新增 `ReceiveMessage(stream)` 与 `AckMessage`。

### 1.2 ReceiveMessage（`grpc.rs`）

- `group`/`topic` 缺失 → 单帧 `Status(BAD_REQUEST)`（RPC 成功、状态在帧内，符合上游语义）；
- 起始位点取 `store.query_offset(group, topic, queue_id)`（与 Remoting 消费组共用同一 offset 表）；
- `batch_size` 夹到 `[1,32]`，`store.read` 读消息；
- 每条消息转成 `Message`：`system_properties` 带 `message_id`/`tag`/`keys`/`queue_id`/`queue_offset`/`receipt_handle`/`born_timestamp`/`store_timestamp`/`delivery_timestamp`，用户属性从 RocketMQ properties 串解析回 map；
- `receipt_handle = "{group}\u{1}{topic}\u{1}{queue}\u{1}{offset}"`（服务端无会话状态，ack 可自解码）；
- 无消息 → 单帧 `Status(OK)`；
- 返回类型 `tokio_stream::Iter<...>`（新增 `tokio-stream` 依赖），每帧 `Result<_, Status>`。

### 1.3 AckMessage

- 解析 receipt handle → `store.update_offset(group, topic, queue, offset+1)`（与 Remoting 位点同一存储）；
- 非法 handle → 该条 `BAD_REQUEST`，其余条目继续；
- 返回每条 `AckMessageResultEntry`（含 message_id/receipt_handle/status）。

## 2. 测试（+1）

`grpc_receive_and_ack_advance_the_consumer_offset`：
1. gRPC 发送 `recv-0`/`recv-1` 两条；
2. `ReceiveMessage(batch_size=2)` 收集流 → 2 条、body 顺序正确、都带 receipt handle；
3. `AckMessage` 两条 → 全部 `OK`；
4. 再次 `ReceiveMessage` → **0 条**（位点已推进到 2）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 186 passed / 0 failed
```

## 3. 未覆盖（G18 剩余）

| 项 | 说明 |
|---|---|
| `invisible_duration` / `auto_renew` | 未实现：消息在 ack 前可被其它消费组/客户端重复收到（同一 group 内未去重） |
| 过滤 | `filter_expression`（TAG/SQL）未生效 |
| 长轮询 | 无消息立即返回，不挂起等待 |
| 重试/死信 | `delivery_attempt` 只回填，无重投与 DLQ 推进 |
| 流控 | 流式返回一次性构造（batch ≤32），无背压 |
| 认证 | 5.x 签名头未校验 |
| 其余 RPC | QueryRoute、QueryAssignment、Heartbeat、ChangeInvisibleDuration、EndTransaction、NotifyClientTermination、Telemetry、ForwardToDLQ |

## 4. 下一步

- R596：`QueryRoute` + `QueryAssignment` + `Heartbeat`（5.x 客户端启动必需），或先实现 `invisible_duration` 的简易不可见队列以补齐消费语义。
