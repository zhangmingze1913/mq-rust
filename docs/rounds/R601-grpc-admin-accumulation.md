# R601 · 5.x gRPC Admin：字段号对齐上游 + 订阅/堆积查询

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：**修正 R600 的 Admin 字段号**（上游 main 在消息前增加了 `deployment_name = 1`，后续字段整体后移），并新增 `ListSubscription`、`DescribeGroupAccumulation` 两个 RPC。Admin 覆盖 6/16。测试 191 → 192。

---

## 1. 修正：R600 使用了过期快照

R600 的字段号取自 protodoc 上较早的快照（`admin.proto@e4994fe`），而上游 main 已加入多租户 `deployment_name` 字段。逐项对齐后的差异：

| 消息 | R600（旧） | 上游 main（R601 修正） |
|---|---|---|
| `AdminSendMessageRequest` | `topic=1, tag=2, key=3, body=4, user_properties=5, system_properties=6` | `deployment_name=1, topic=2, tag=3, key=4, body=5, user_properties=6, system_properties=7, ext_info=8` |
| `DescribeTopicStatusRequest` | `topic=1` | `deployment_name=1, topic=2` |
| `GetTopicRouteRequest` | `topic=1, network_type=2, protocol_type=3, stream_request_type=4, client_address=5` | `deployment_name=1, topic=2, network_type=3, protocol_type=4, stream_request_type=5, client_address=6` |
| `GetTopicRouteRequest.NetworkType` | `UNSPECIFIED=0, INTERNET=1, INTRANET=2, VIP=3` | `INTERNAL=0, INTERNET=1, INTRANET=2` |
| `GetProxyRuntimeStats*` | 一致 | 一致 |

旧快照会让 5.x 客户端把 `deployment_name` 当 topic 读取，属于**互操作缺陷**；本轮按上游 main 全部改正，并在测试中补齐 `deployment_name`/`ext_info` 字段。

## 2. 新增 RPC

### 2.1 ListSubscription

```proto
message ListSubscriptionRequest {
  optional string deployment_name = 1;
  optional Resource topic = 2;
  optional Resource group = 3;
}
message SubscriptionInfo {
  Resource group = 1; Resource topic = 2; FilterExpression expression = 3;
  bool online = 4; google.protobuf.Timestamp last_update_timestamp = 5;
  MessageModel message_model = 6; bool subscription_consistency = 7;
}
message ListSubscriptionResponse { Status status = 1; repeated SubscriptionInfo subscription_info = 2; }
enum MessageModel { MESSAGE_MODEL_UNSPECIFIED = 0; CLUSTERING = 1; BROADCASTING = 2; LITE_SELECTIVE = 3; }
```

- 数据源：`BrokerStore` 的 `subscriptions` 表（Remoting `HEART_BEAT` 写入）；
- 新增 `store.subscriptions()` 访问器（返回 group/topic/filter）；
- 支持 group/topic 过滤（都为空 = 全量）；`expression` 以 `FilterType::TAG` 返回；`online` 填 false（未跟踪在线连接）。

### 2.2 DescribeGroupAccumulation

```proto
message DescribeGroupAccumulationRequest {
  optional string deployment_name = 1;
  Resource group = 2;
  repeated Resource topics = 3;
  optional string lite_topic = 4;
}
message DescribeGroupAccumulationResponse {
  message GroupAccumulation {
    int64 inflight_messages = 1; int64 ready_messages = 2; int64 accumulation = 3;
    google.protobuf.Duration deliver_delay_time = 4; int64 last_consume_timestamp = 5;
  }
  Status status = 1; GroupAccumulation accumulation = 2;
  map<string, GroupAccumulation> topic_accumulation = 3;
  map<string, GroupAccumulation> lite_topic_accumulation = 4;
}
```

- group 为空 → `BAD_REQUEST`；
- topics 为空则统计所有已知 topic；
- 每个 topic 的 `ready = Σ_queue max(0, max_offset(queue) - group_committed(queue))`；
- `inflight` 暂填 0（不可见表在 `MessagingSvc` 内，未与 Admin 共享）、`last_consume_timestamp` 暂 0；
- 返回聚合值 + 按 topic 的明细。

## 3. 测试（+1）

`grpc_admin_accumulation_and_subscriptions`（真实 broker 进程）：
1. Admin 发送 2 条到 `acc-topic`；
2. `DescribeGroupAccumulation(group=acc-group, topics=[acc-topic])` → `ready=2, accumulation=2`，明细 `acc-topic.accumulation=2`；
3. gRPC `ReceiveMessage(batch=1)` + `AckMessage` 推进位点；
4. 再次查询 → `accumulation=1`；
5. 空 group → `BAD_REQUEST`；
6. `ListSubscription(group=acc-group)` → `OK` 且列表为空（未发生 Remoting 心跳）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 192 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `inflight_messages` | 未与 gRPC 不可见表打通，恒 0 |
| `online`/`message_model` 真实性 | 未跟踪客户端连接，恒 false / CLUSTERING |
| 其余 Admin RPC | DescribeSubscription、DeleteSubscription、ListConsumerConnection、GetConsumerRunningInfo、ResetGroupOffset、QueryMessage、QueryTimeSpan、PrintThreadStackTrace、VerifyMessage、ChangeLogLevel |
| 认证 | 5.x 签名头未校验 |

## 5. 下一步

- R602：`QueryMessage`/`ListMessage`（复用 IndexFile 与时间范围查询）或 `ResetGroupOffset`（位点重置），继续补 Admin 覆盖面。
