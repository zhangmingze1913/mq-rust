# R610 · 5.x gRPC 数据面补齐：RecallMessage + SyncLiteSubscription（17/17）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：最后两个数据面 RPC 落地——延迟消息撤回与 lite 订阅同步。**MessagingService 16/17 → 17/17**（此前统计为 15/17，R610 同时补上延迟发送）。测试 200 → 202。

---

## 1. 延迟消息发送（为撤回提供真实对象）

此前 gRPC `SendMessage` 忽略 `delivery_timestamp`/`delay_level`，消息立即入库，撤回没有可撤回的对象。本轮：

- `delay_due_ms(SystemProperties, now)`：
  - `delivery_timestamp` 在未来 → 使用该时间；
  - 否则 `delay_level`（1–18）按 RocketMQ 延迟表换算（1s/5s/10s/30s/1m…2h）。
- 命中延迟时调用 `store.schedule_delay(msg, due)`，**不入 CommitLog**；返回的 `SendResultEntry.recall_handle = message_id`；
- 已有后台循环（main.rs，200ms）把到期消息 `due_delayed` 后 append 入库，因此消费端到期后才可见。

## 2. RecallMessage

```proto
message RecallMessageRequest { Resource topic = 1; string recall_handle = 2; }
message RecallMessageResponse { Status status = 1; string message_id = 2; }
```

- `recall_handle` 为空 → `BAD_REQUEST`；
- `store.cancel_delay(handle)`（新增）移除延迟表并写入 `recalled` 延迟事件：
  - 命中 → `OK` + `message_id`；
  - 未命中（不存在/已投递）→ `NOT_FOUND`；
- 普通消息不产生 `recall_handle`（发送结果为空），与上游“仅延迟消息支持撤回”一致。

## 3. SyncLiteSubscription

```proto
enum LiteSubscriptionAction { PARTIAL_ADD = 0; PARTIAL_REMOVE = 1; COMPLETE_ADD = 2; COMPLETE_REMOVE = 3; }
message OffsetOption { enum Policy { LAST = 0; MIN = 1; MAX = 2; } oneof offset_type { Policy policy = 1; int64 offset = 2; int64 tail_n = 3; int64 timestamp = 4; } }
message SyncLiteSubscriptionRequest {
  LiteSubscriptionAction action = 1; Resource topic = 2; Resource group = 3;
  repeated string lite_topic_set = 4; optional int64 version = 5; OffsetOption offset_option = 6;
}
message SyncLiteSubscriptionResponse { Status status = 1; }
```

- group + bind topic 必填（否则 `BAD_REQUEST`）；
- `store.sync_lite_subscription(group, topic, action, set)` 维护 `(group, bind_topic) -> BTreeSet<lite_topic>`：
  - `PARTIAL_ADD` 并集、`PARTIAL_REMOVE` 差集、`COMPLETE_ADD` 覆盖、`COMPLETE_REMOVE` 清空；
- `offset_option` 已解析但**未应用**（lite 主题独立位点尚未实现，文档标注）。

## 4. 测试（+2）

### 4.1 `grpc_recall_delay_message_and_sync_lite_subscription`（真实 broker）

1. 发送 `delivery_timestamp=now+60s` 的消息 → `SendResultEntry.status=OK`、`recall_handle=message_id`；
2. `PullMessage` 该 topic → **0 条**（延迟未到期不可见）；
3. `RecallMessage("")` → `BAD_REQUEST`；
4. `RecallMessage(recall-msg-1)` → `OK` 且 `message_id` 正确；
5. 再次撤回 → `NOT_FOUND`；
6. 普通消息的 `recall_handle` 为空；
7. `SyncLiteSubscription(PARTIAL_ADD [lite-a,lite-b])` → `OK`；`COMPLETE_REMOVE` → `OK`；缺 group → `BAD_REQUEST`。

### 4.2 `lite_subscription_actions`（store 单元测试）

覆盖 PARTIAL_ADD 并集、PARTIAL_REMOVE 差集、COMPLETE_ADD 覆盖、COMPLETE_REMOVE 清空，并断言每一步的绑定集合。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 202 passed / 0 failed
```

## 5. 覆盖情况

| 服务 | 覆盖 |
|---|---|
| MessagingService | **17/17 RPC** |
| Admin | **16/16 RPC** |

## 6. 未覆盖

| 项 | 说明 |
|---|---|
| `OffsetOption` | 解析但未应用（lite 位点独立管理） |
| lite 订阅持久化 | 仅内存，重启丢失 |
| 延迟等级 | 使用固定 18 级表，不支持自定义投递时间精度之外的分级调整 |
| Recall 校验 | 不校验 topic 与 handle 是否匹配 |
| 认证/过滤/长轮询 | 仍未实现 |
| 5.x SDK 冒烟 | 仍缺真实 Java SDK 联调 |

## 7. 下一步

- R611：认证（gRPC metadata `x-mq-authorization` HMAC 校验 + ACL）或 4.9.8 剩余项（G6 `suggestWhichBrokerId` 读扩散）；也可补 lite 订阅持久化与 `OffsetOption`。
