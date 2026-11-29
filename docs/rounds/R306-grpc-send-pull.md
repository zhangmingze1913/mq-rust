# R306 · gRPC Send/Pull 数据面（自定义 Proto）

> 日期：2026-11-30  
> 结果：Admin gRPC 新增 `SendMessage` / `PullMessage`，可直接通过 gRPC 收发消息；这是自定义 proto，不是 RocketMQ 5.x 官方 `apache.rocketmq.v2`。

---

## 1. 接口

```proto
rpc SendMessage(SendMessageRequest) returns (SendMessageResponse);
rpc PullMessage(PullMessageRequest) returns (PullMessageResponse);

message SendMessageRequest {
  string topic = 1;
  bytes body = 2;
  string keys = 3;
  int32 queue_id = 4;
}
message SendMessageResponse {
  string msg_id = 1;
  int64 queue_offset = 2;
  int64 physical_offset = 3;
}
message PullMessageRequest {
  string topic = 1;
  int32 queue_id = 2;
  int64 offset = 3;
  uint32 max = 4;
}
message PullMessageResponse {
  repeated IndexMessage messages = 1;
  int64 next_offset = 2;
}
```

## 2. 行为

- `SendMessage`：构造 `StoredMessage`，写 `KEYS` 属性，调用 `store.append`；
- `PullMessage`：调用 `store.read(topic,queue,offset,max)`，`max` clamp 1..=1000；
- 复用 `IndexMessage` 作为消息载体。

## 3. 测试

新增 `grpc_send_pull_roundtrip`：

```text
send(topic=grpc, body=hello, keys=K1)
-> msg_id 非空、queue_offset=0
pull(offset=0)
-> 1 条、msg_id 一致、next_offset=0
```

```text
workspace: 107 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- **不是** RocketMQ 5.x 官方 gRPC 协议，官方 Java/C++ gRPC SDK 不可直接使用；
- 没有 Proxy 进程/转发；
- 没有 gRPC 客户端生成代码；
- 没有流式消费、长轮询、ACL。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（107 项）
```
