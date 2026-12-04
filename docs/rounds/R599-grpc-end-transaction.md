# R599 · 5.x gRPC：事务消息 EndTransaction

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：gRPC 能发送**事务半消息**（`message_type=TRANSACTION` → `store.prepare_half`），并通过 `EndTransaction` 提交/回滚，提交后经 Remoting 拉取可见。测试 189 → 190。

---

## 1. Proto 子集扩展（字段号与上游一致）

```proto
enum TransactionResolution {
  TRANSACTION_RESOLUTION_UNSPECIFIED = 0;
  COMMIT = 1;
  ROLLBACK = 2;
}
enum TransactionSource {
  SOURCE_UNSPECIFIED = 0;
  SOURCE_CLIENT = 1;
  SOURCE_SERVER_CHECK = 2;
}
message EndTransactionRequest {
  Resource topic = 1;
  string message_id = 2;
  string transaction_id = 3;
  TransactionResolution resolution = 4;
  TransactionSource source = 5;
  string trace_context = 6;
}
message EndTransactionResponse { Status status = 1; }
rpc EndTransaction(EndTransactionRequest) returns (EndTransactionResponse) {}
```

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

### 2.1 SendMessage 支持事务半消息

- `system_properties.message_type == MESSAGE_TYPE_TRANSACTION` → 调用 `store.prepare_half(stored)`（复用既有 `mq-txn` 半消息机制：写入 `%RMQ_SYS_TRANS_HALF_TOPIC%`、记录 `REAL_TOPIC/REAL_QUEUE_ID`），否则走普通 `append`；
- 响应 `SendResultEntry.transaction_id = message_id`，客户端可据此发起 `EndTransaction`。

### 2.2 EndTransaction

| 条件 | 行为 |
|---|---|
| `message_id` 与 `transaction_id` 都为空 | `BAD_REQUEST` |
| `resolution=COMMIT` 且找到半消息 | `commit_half` → 消息落入真实 topic，`OK` |
| `resolution=COMMIT` 但不存在 | `NOT_FOUND("half message not found")` |
| `resolution=ROLLBACK` | `rollback_half` → 丢弃半消息，`OK` |
| 其他/未指定 resolution | `BAD_REQUEST("resolution must be COMMIT or ROLLBACK")` |

## 3. 测试（+1）

`grpc_end_transaction_commits_and_rolls_back`（真实 broker 进程）：
1. 发送事务消息 `tx-msg-1` → entry `OK` 且 `transaction_id=tx-msg-1`；
2. Remoting 拉取 → **0 条**（半消息不可见）；
3. `EndTransaction(COMMIT)` → `OK`，拉取循环直到收到 body `tx-commit`；
4. 发送 `tx-msg-2` 并 `EndTransaction(ROLLBACK)` → `OK`，拉取仍为空；
5. 对不存在的 `tx-missing` 提交 → `NOT_FOUND`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 190 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `SOURCE_SERVER_CHECK` 回查 | 未实现服务端通过 Telemetry 向下游发 `RecoverOrphanedTransaction`，等待客户端二次确认 |
| 事务超时 | 依赖既有 `expire_half/due_half` 定时任务（Remoting 路径已配置），gRPC 侧未新增配置 |
| 校验器 | `NOT_FOUND` 与 `BAD_REQUEST` 的细粒度错误码（上游有 `INVALID_TRANSACTION_ID` 等）未区分 |
| 批量事务 | 一条请求多消息时逐条处理，任一条失败不影响其它（上游 MULTIPLE_RESULTS 语义） |
| 5.x 事务客户端联调 | 需 JDK/容器 |

## 5. 下一步

- R600：`ForwardMessageToDeadLetterQueue`（消费位点推进 + DLQ 落库）或 gRPC **Admin 服务**（上游 `apache.rocketmq.v2.Admin`：`GetTopicList/GetBrokerClusterInfo/...`），把 5.x RPC 覆盖继续推向 17/17。
