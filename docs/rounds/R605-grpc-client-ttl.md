# R605 · 5.x gRPC：客户端 TTL 与 ConsumerRunningInfo 队列快照

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：客户端注册表增加 **TTL 过期**（默认 120s，`MQ_GRPC_CLIENT_TTL_MS` 可配），`ConsumerRunningInfo` 补齐 `MessageQueueItem`/`ProcessQueueInfo`/`ConsumeStatus` 三张表。测试 195 → 196。

---

## 1. 客户端 TTL（`crates/mq-broker/src/grpc.rs`）

- `client_ttl_ms()`：`MQ_GRPC_CLIENT_TTL_MS`，默认 `120_000`；
- `prune_clients(&registry)`：移除 `now - last_seen_ms > ttl` 的条目；
- 调用点：**Heartbeat 登记前**、`ListConsumerConnection`、`GetProxyRuntimeStats`、`ListSubscription`（online 判定前）、`GetConsumerRunningInfo`。
- 效果：客户端断开后不再永久计入 `connections`/`online`。

## 2. ConsumerRunningInfo 表（proto 字段号取自上游 `admin.proto`）

```proto
message ProcessQueueInfo {
  int64 commit_offset = 1; int64 cached_msg_min_offset = 2; int64 cached_msg_max_offset = 3;
  int32 cached_msg_count = 4; int32 cached_msg_size_in_mib = 5;
  bool locked = 9; int64 try_unlock_times = 10; int64 last_lock_timestamp = 11;
  bool dropped = 12; int64 last_pull_timestamp = 13; int64 last_consume_timestamp = 14;
}
message MessageQueueItem { MessageQueue message_queue = 1; ProcessQueueInfo process_queue_info = 2; }
message ConsumeStatus { double receive_rt = 1; ... int64 consume_failed_msgs = 6; }
message ConsumerRunningInfo {
  map<string,string> properties = 1;
  map<string,FilterExpression> subscriptions = 2;
  repeated MessageQueueItem message_queue_table = 3;
  map<string,ConsumeStatus> consume_status_table = 4;
}
```

构建方式（broker 侧视角，非客户端上报）：

- `subscriptions`：`store.subscriptions()` 中该 group 的条目；
- 对每个订阅 topic、每个队列（`store.queue_nums()`）生成一个 `MessageQueueItem`：
  - `commit_offset` = `query_offset(group, topic, queue)`
  - `cached_msg_min_offset`/`cached_msg_max_offset` = `min_offset`/`max_offset`
  - `cached_msg_count` = max-min，`locked=true`，其余计数/时间戳为 0；
- `consume_status_table[topic]` = 全 0 的 `ConsumeStatus`。

## 3. 测试（+1）

`grpc_admin_client_ttl_and_running_tables`（broker 以 `MQ_GRPC_CLIENT_TTL_MS=400` 启动）：
1. gRPC 心跳登记 `ttl-client` → `ListConsumerConnection` 可见；
2. 等待 700ms → 再过 TTL 查询 → **0 个客户端**（已过期）；
3. 用**真实 Remoting `HEART_BEAT`**（JSON body 含 `consumerDataSet/subscriptionDataSet`）为 `tbl-group` 注册 `tbl-topic` 订阅；
4. gRPC 心跳登记 `tbl-client`，`GetConsumerRunningInfo`：
   - `subscriptions` 含 `tbl-topic`；
   - `consume_status_table` 含该 topic；
   - `message_queue_table` 非空且 `process_queue_info.locked == true`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 196 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 快照真实性 | 队列表是 broker 侧估算（commit/min/max），不是客户端上报的 process queue |
| `ConsumeStatus` | 全 0，未统计 RT/TPS/失败数 |
| 客户端版本/hostname | 未从 metadata 提取 |
| 订阅一致性 | `subscription_consistency` 恒 true |
| TTL 粒度 | 只在请求路径触发清理，无后台定时器（长时间无请求则条目暂留内存） |

## 5. 下一步

- R606：`ForwardMessageToDeadLetterQueue`（DLQ 闭环）或 `QueryTimeSpan`/`PrintThreadStackTrace` 等剩余 Admin RPC；也可补 `Telemetry` 的 Settings.publishing/subscription 解析以填充真实客户端信息。
