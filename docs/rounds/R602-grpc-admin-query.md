# R602 · 5.x gRPC Admin：QueryMessage 与 ResetGroupOffset

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：Admin 新增消息诊断 `QueryMessage`（按 message id / key / 时间范围）与位点重置 `ResetGroupOffset`（按时间戳逐队列重置）。Admin 覆盖 6/16 → 8/16。测试 192 → 193。

---

## 1. Proto（字段号取自上游 main 的 `admin.proto`）

```proto
message ListMessageRequest {
  optional string deployment_name = 1;
  Resource topic = 2;
  int32 max_message_nums = 3;
  google.protobuf.Timestamp begin_timestamp = 4;
  google.protobuf.Timestamp end_timestamp = 5;
  oneof search_key {
    string message_id = 6;
    string message_key = 7;
    string subscription = 8;
    string lite_topic = 14;
  }
  optional string scroll_id = 9;
  optional int32 page_num = 10;
  optional int32 page_size = 11;
  optional string broker_name = 12;
  optional int32 queue_id = 13;
}
message ListMessageResponse { Status status = 1; repeated Message messages = 2; string scroll_id = 3; }

message ResetGroupOffsetRequest {
  optional string deployment_name = 1;
  Resource group = 2;
  Resource topic = 3;
  google.protobuf.Timestamp reset_timestamp = 4;
}
message ResetGroupOffsetResponse { Status status = 1; }

service Admin {
  ...
  rpc QueryMessage(ListMessageRequest) returns (ListMessageResponse) {}
  rpc ResetGroupOffset(ResetGroupOffsetRequest) returns (ResetGroupOffsetResponse) {}
}
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

### 2.1 QueryMessage

| `search_key` | 行为 |
|---|---|
| `message_id` | `store.message_by_id` |
| `message_key` | `store.query_by_key(topic, key, max)` |
| `subscription` | 当前按 key 处理（标签表达式过滤未实现） |
| `lite_topic` / 未设置 | 必须给 topic；`store.query_by_time(begin, end, max)`，缺省时间范围 `[0, now]` |

- `max_message_nums` 夹到 `[1,200]`；
- 返回的消息清空 `receipt_handle / invisible_duration / delivery_attempt`（admin 视图没有消费者会话）；`scroll_id` 暂空。

### 2.2 ResetGroupOffset

- `group`/`topic` 必填，否则 `BAD_REQUEST`；
- `reset_timestamp` 缺省用当前时间；
- 对每个队列：`offset_by_timestamp(topic, queue, ts)` 得到应重置到的位点，写回 `update_offset(group, topic, queue, offset)`；
- 返回 `OK`。

## 3. 测试（+1）

`grpc_admin_query_message_and_reset_offset`（真实 broker 进程）：
1. Admin 发送 `query-0`（key=k0）、`query-1`（key=k1）；
2. `QueryMessage(message_id)` → 1 条 `query-0`；
3. `QueryMessage(message_key=k1)` → 1 条 `query-1`；
4. `QueryMessage`（时间范围缺省）→ 至少 2 条且两条 body 都在；
5. `ResetGroupOffset(group=reset-group, topic, 时间戳=now+1s)` → `OK`；
6. `DescribeGroupAccumulation` → `accumulation=0`（位点已推到末尾）；
7. 缺 group 的 `ResetGroupOffset` → `BAD_REQUEST`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 193 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `subscription` 搜索 | 仅按 key 处理，未做 TAG/SQL92 过滤 |
| 分页 | `scroll_id`/`page_num`/`page_size` 未实现（一次返回 ≤200 条） |
| 过滤条件 | `broker_name`/`queue_id`/`lite_topic` 忽略 |
| 时间语义 | `begin/end` 用 IndexFile 时间索引，秒级精度 |
| ResetGroupOffset 返回 | 未校验位点是否真的存在（空 topic 也返回 OK） |
| 其余 Admin RPC | DescribeSubscription/DeleteSubscription/ListConsumerConnection/GetConsumerRunningInfo/QueryTimeSpan/PrintThreadStackTrace/VerifyMessage/ChangeLogLevel |

## 5. 下一步

- R603：`ListConsumerConnection`/`GetConsumerRunningInfo`（需要开始跟踪客户端连接）或 `ChangeLogLevel`（简单但需动态日志级别）；也可转 4.9.8 的 `suggestWhichBrokerId` 读扩散（G6）。
