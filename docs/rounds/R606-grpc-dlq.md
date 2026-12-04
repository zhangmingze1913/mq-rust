# R606 · 5.x gRPC：ForwardMessageToDeadLetterQueue

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：数据面新增 `ForwardMessageToDeadLetterQueue`——把超过最大投递次数的消息转发到 `%DLQ%<group>`，并推进消费位点避免重投。MessagingService 覆盖 9/17 → 10/17。测试 196 → 197。

---

## 1. Proto（字段号取自上游 `service.proto`）

```proto
message ForwardMessageToDeadLetterQueueRequest {
  Resource group = 1;
  Resource topic = 2;
  string receipt_handle = 3;
  string message_id = 4;
  int32 delivery_attempt = 5;
  int32 max_delivery_attempts = 6;
  optional string lite_topic = 7;
}
message ForwardMessageToDeadLetterQueueResponse { Status status = 1; }
rpc ForwardMessageToDeadLetterQueue(ForwardMessageToDeadLetterQueueRequest)
    returns (ForwardMessageToDeadLetterQueueResponse) {}
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

1. 解析 receipt handle（`group/topic/queue/offset`）；`group`/`topic` 请求字段为空时回退到 handle 中的值；
2. 非法 handle → `BAD_REQUEST("invalid receipt handle")`；
3. 从 `store.read(topic, queue, offset, 1)` 找到该 offset 的消息，找不到 → `NOT_FOUND`；
4. 复制消息到 `%DLQ%{group}`：
   - 追加 `REAL_TOPIC`、`REAL_QUEUE_ID`、`REAL_QUEUE_OFFSET` 属性；
   - `topic` 改为 DLQ、`queue_id/queue_offset/physical_offset` 归零后 `store.append`；
5. 移除该消息的不可见窗口项；若 `offset >= committed` 则把消费位点推进到 `offset+1`（与 Ack 一致）；
6. 返回 `OK`（上游由客户端按 `delivery_attempt > max_delivery_attempts` 决定是否调用，broker 只执行）。

## 3. 测试（+1）

`grpc_forward_to_dead_letter_queue`（真实 broker 进程）：
1. 发送 `dlq-msg-1` 到 `dlq-topic`，gRPC 消费拿到 receipt handle；
2. 非法 receipt → `BAD_REQUEST`；
3. 合法转发 → `OK`；
4. Remoting 拉取 `%DLQ%dlq-group` → body=`dlq-hello`，properties 含 `REAL_TOPIC\u{1}dlq-topic` 与 `REAL_QUEUE_ID\u{1}0`；
5. 再次 gRPC 消费 `dlq-topic` → **0 条**（位点已推进，原消息不重投）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 197 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 投递次数 | `delivery_attempt/max_delivery_attempts` 未在 broker 侧强制校验（按上游由客户端判断） |
| DLQ 权限/配额 | DLQ topic 无独立 perm、无限流 |
| 重试策略 | 未实现退避重投（当前只有不可见窗口） |
| 指标 | 未统计 DLQ 转发数量 |
| lite topic | 未支持 |

## 5. 下一步

- R607：剩余 Admin RPC（`QueryTimeSpan`、`PrintThreadStackTrace`、`VerifyMessage`、`DescribeSubscription`/`DeleteSubscription`）继续补齐；或回到 4.9.8 的 `suggestWhichBrokerId` 读扩散（G6）。
