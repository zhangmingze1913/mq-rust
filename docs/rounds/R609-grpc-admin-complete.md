# R609 · 5.x gRPC Admin 补齐至 16/16

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：一次性补齐剩余 5 个上游 Admin RPC——`DescribeSubscription`、`DeleteSubscription`、`QueryTimeSpan`、`PrintThreadStackTrace`、`VerifyMessage`。**Admin 覆盖 11/16 → 16/16**。测试 199 → 200。

---

## 1. Proto（字段号逐条取自上游 main 的 `admin.proto`）

| 消息 | 字段 |
|---|---|
| `DescribeSubscriptionRequest` | `deployment_name=1`(opt)、`topic=2`(opt)、`group=3`(opt) |
| `DescribeSubscriptionResponse` | `status=1`、`repeated ClientSubscriptionInfo client_subscription_info=2`；嵌套 `ClientSubscriptionInfo{client_info=1, subscription_info=2}` |
| `DeleteSubscriptionRequest` | `deployment_name=1`、`topic=2`、`group=3`、`expression=4` |
| `DeleteSubscriptionResponse` | `status=1` |
| `QueryTimeSpanRequest` | `deployment_name=1`、`group=2`、`repeated topics=3` |
| `QueryTimeSpanResponse` | `status=1`、`repeated QueueTimeSpan queue_time_span_list=2`；嵌套 `QueueTimeSpan{message_queue=1, min_timestamp=2, max_timestamp=3, consume_timestamp=4, delay_time_ms=5}` |
| `PrintThreadStackTraceRequest` | `deployment_name=1`、`client_id=2`、`group=3` |
| `PrintThreadStackTraceResponse` | `status=1`、`thread_stack_trace=2`(opt) |
| `VerifyMessageRequest` | `deployment_name=1`、`client_id=2`、`group=3`、`topic=4`、`message_id=5` |
| `VerifyMessageResponse` | `status=1` |

## 2. 实现语义（`crates/mq-broker/src/grpc.rs`）

| RPC | 行为 |
|---|---|
| `DescribeSubscription` | group/topic 至少给一个（否则 `BAD_REQUEST`）；对订阅表中匹配项，按**该 group 的在线客户端**逐条返回 `ClientSubscriptionInfo`（无在线客户端时列表为空） |
| `DeleteSubscription` | group+topic 必填；调用新增的 `store.remove_subscription`，返回 `OK`（不存在也视为成功） |
| `QueryTimeSpan` | group 必填；topics 为空时取该 group 的全部订阅 topic；逐 topic × 队列计算 `min/max_timestamp`（首/末消息的 `store_timestamp`）、`consume_timestamp`（位点处消息时间，位点已到末尾则取当前时间）、`delay_time_ms = max(0, max-consume)` |
| `PrintThreadStackTrace` | 客户端必须在线（否则 `NOT_FOUND`）；**mq-rust 不采集线程栈**，`thread_stack_trace` 返回说明文本（已在文档标注，避免误导） |
| `VerifyMessage` | `client_id`/`message_id` 必填（否则 `BAD_REQUEST`）；消息不存在 → `NOT_FOUND`；存在 → `OK`（未真正下发到客户端消费，已标注） |

## 3. 测试（+1）

`grpc_admin_subscription_and_time_span`（真实 broker 进程）：
1. Admin 发送 2 条消息到 `span-topic`；用真实 Remoting `HEART_BEAT` 注册 `span-group/span-topic` 订阅（表达式 `tagA`），再用 gRPC 心跳登记 `span-client`；
2. `DescribeSubscription(group)` → 1 条 `ClientSubscriptionInfo`，client_id=`span-client`、online=true、expression=`tagA`；
3. `QueryTimeSpan(group, topics=[span-topic])` → 列表非空、`max_timestamp>0`、`delay_time_ms>=0`；
4. `PrintThreadStackTrace(span-client)` → `OK` 且文本含 client_id；未知 client → `NOT_FOUND`；
5. `VerifyMessage(已有 message_id)` → `OK`；不存在 → `NOT_FOUND`；
6. `DeleteSubscription` → `OK`，再 `DescribeSubscription` 为空；缺 group/topic → `BAD_REQUEST`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 200 passed / 0 failed
```

## 4. 覆盖情况

- 上游 **Admin 16/16 RPC 已全部实现**；
- 上游 MessagingService 17 个 RPC 中实现 15 个，剩余 `RecallMessage`、`SyncLiteSubscription`。

## 5. 未覆盖（语义层面）

| 项 | 说明 |
|---|---|
| `PrintThreadStackTrace` | 返回说明文本，不是真实线程栈 |
| `VerifyMessage` | 只校验消息存在，未驱动客户端消费 |
| `DeleteSubscription` | 不通知客户端，仅删 broker 侧订阅表 |
| `QueryTimeSpan` | 依赖 broker 侧 `store_timestamp`，非客户端消费时间 |
| 认证 | 仍未校验签名 |
| 5.x SDK 冒烟 | 仍缺真实 Java SDK 联调 |

## 6. 下一步

- R610：`RecallMessage`（延迟消息撤回）或 `SyncLiteSubscription`（lite 主题订阅同步）+ 服务端 `isLite` 语义，完成数据面 17/17；之后转 4.9.8 剩余项（G6 `suggestWhichBrokerId` 读扩散）或认证。
