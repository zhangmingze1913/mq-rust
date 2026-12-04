# R607 · 5.x gRPC 数据面：消费者位点三件套

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：新增 `GetOffset`、`UpdateOffset`、`QueryOffset` 三个位点 RPC，简单消费者可以查询/提交进度与按策略查询队列位点。MessagingService 覆盖 10/17 → 13/17。测试 197 → 198。

---

## 1. Proto（字段号取自上游 `service.proto`）

```proto
message GetOffsetRequest { Resource group = 1; MessageQueue message_queue = 2; }
message GetOffsetResponse { Status status = 1; int64 offset = 2; }
message UpdateOffsetRequest { Resource group = 1; MessageQueue message_queue = 2; int64 offset = 3; }
message UpdateOffsetResponse { Status status = 1; }
enum QueryOffsetPolicy {
  QUERY_OFFSET_POLICY_UNSPECIFIED = 0; BEGINNING = 1; END = 2; TIMESTAMP = 3;
}
message QueryOffsetRequest {
  MessageQueue message_queue = 1;
  QueryOffsetPolicy query_offset_policy = 2;
  google.protobuf.Timestamp timestamp = 3;
}
message QueryOffsetResponse { Status status = 1; int64 offset = 2; }
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

| RPC | 行为 |
|---|---|
| `GetOffset` | group + message_queue 必填，返回 `store.query_offset(group, topic, queue)`（该 group 已提交位点，未提交为 0） |
| `UpdateOffset` | group/topic 必填且 `offset >= 0`，调用 `store.update_offset`（与 Remoting/gRPC 消费共用同一 offset 表） |
| `QueryOffset` | message_queue 必填；`BEGINNING` → `min_offset`、`END` → `max_offset`、`TIMESTAMP` → `offset_by_timestamp(ts)`（缺省当前时间）；未指定策略 → `BAD_REQUEST` |

失败时 `offset = -1` 并带 `Status`。

## 3. 测试（+1）

`grpc_offsets_query_and_update`（真实 broker 进程）：
1. 发送 3 条 `offset-0/1/2`；
2. `QueryOffset(BEGINNING)=0`、`(END)=3`、`(TIMESTAMP=now+1s)=3`；
3. 新 group `GetOffset` → 0；
4. `UpdateOffset(group, 2)` → `OK`，再 `GetOffset` → 2；
5. 以该 group `ReceiveMessage` → **只收到 `offset-2`**（位点生效）；
6. `UpdateOffset(-1)` → `BAD_REQUEST`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 198 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `PullMessage` | 未实现（数据面剩余 RPC） |
| `RecallMessage`/`SyncLiteSubscription` | 未实现 |
| 位点校验 | `UpdateOffset` 不校验是否超过 `max_offset`（RocketMQ 允许预提交） |
| 多队列 | 调用方需逐队列查询/提交（无批量） |
| 认证 | 未校验签名 |

## 5. 下一步

- R608：`PullMessage`（服务端流拉取，与 Receive 类似但按 offset 显式）或 Admin 剩余 RPC（`QueryTimeSpan`/`PrintThreadStackTrace`/`VerifyMessage`/`DescribeSubscription`/`DeleteSubscription`）。优先 `PullMessage`，补齐数据面到 14/17。
