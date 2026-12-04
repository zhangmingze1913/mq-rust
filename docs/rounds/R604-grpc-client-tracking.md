# R604 · 5.x gRPC：客户端连接跟踪与 Admin 连接查询

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：Heartbeat 现在登记 gRPC 客户端（`x-mq-client-id` 元数据或对端地址），Admin 新增 `ListConsumerConnection`、`GetConsumerRunningInfo`，并让 `GetProxyRuntimeStats` 的 connections/producers/consumers 与 `ListSubscription.online` 变成真实值。Admin 覆盖 9/16 → 11/16。测试 194 → 195。

---

## 1. 客户端登记（`crates/mq-broker/src/grpc.rs`）

```rust
struct ClientEntry { client_id, group, client_type, egress_ip, last_seen_ms }
type ClientRegistry = Arc<Mutex<Vec<ClientEntry>>>;
```

- `serve()` 创建一个 `ClientRegistry`，同时注入 `MessagingSvc` 与 `MessagingAdminSvc`；
- `Heartbeat`：
  - `client_id` 取自 gRPC metadata `x-mq-client-id`（5.x SDK 会带），缺失时退化为 `remote_addr`；
  - 记录 `group`、`client_type`、`egress_ip`、`last_seen_ms`；同一 client_id 重复心跳时更新；
  - `client_type=UNSPECIFIED` 仍返回 `BAD_REQUEST`（不入表）。

## 2. Admin RPC（字段号取自上游 main）

### 2.1 ListConsumerConnection

```proto
message ListConsumerConnectionRequest { optional string deployment_name = 1; Resource group = 2; optional Resource topic = 3; optional string liteTopic = 4; }
message ListConsumerConnectionResponse { Status status = 1; repeated ClientInfo client_info = 2; }
message ClientInfo { string client_id = 1; string version = 2; string language = 3; string hostname = 4; string egress_ip = 5; MessageModel message_model = 6; }
```

- 按 group 过滤（空 group = 全部），返回 `client_id`、`version`（broker 版本）、`language=RUST`、`egress_ip`、`model=CLUSTERING`。

### 2.2 GetConsumerRunningInfo

```proto
message GetConsumerRunningInfoRequest { optional string deployment_name = 1; Resource group = 2; string client_id = 3; }
message GetConsumerRunningInfoResponse { Status status = 1; ConsumerRunningInfo consumer_running_info = 2; }
message ConsumerRunningInfo { map<string,string> properties = 1; map<string,FilterExpression> subscriptions = 2; }
```

- 未找到 client → `NOT_FOUND("client is not connected")`；
- `properties` 含 `clientId/group/clientType/lastSeenMs`；
- `subscriptions` 来自 `store.subscriptions()`（按 group 过滤），表达式按 TAG 返回。

### 2.3 真实指标

- `GetProxyRuntimeStats.connections/producers/consumers` 现在从注册表统计；
- `ListSubscription.online` = 该 group 是否有已登记客户端。

## 3. 测试（+1）

`grpc_admin_client_connection_tracking`（真实 broker 进程）：
1. 带 `x-mq-client-id=client-track-1` 的 `Heartbeat(PUSH_CONSUMER, group=track-group)` → `OK`；
2. `ListConsumerConnection(group)` → 1 个 client，`client_id`/`language` 正确；
3. `GetConsumerRunningInfo(client-track-1)` → `OK`，properties 的 `clientId`/`group` 正确；
4. 查询未知 client → `NOT_FOUND`；
5. `GetProxyRuntimeStats` → `connections>=1`、`consumers>=1`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 195 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 客户端过期 | 无 TTL 清理，客户端断开后条目仍在（只更新 last_seen_ms） |
| version/hostname | version 填 broker 版本、hostname 空；未从 metadata 提取 SDK 版本 |
| `MessageQueueItem`/`ConsumeStatus` | `ConsumerRunningInfo` 只返回 properties/subscriptions，队列快照与消费统计未实现 |
| topic 级订阅归属 | `ListConsumerConnection` 的 topic 过滤与每客户端订阅未关联 |
| 认证 | 未校验签名 |

## 5. 下一步

- R605：客户端 TTL 清理 + `MessageQueueItem`/`ConsumeStatus`（让 `ConsumerRunningInfo` 完整），或 `ForwardMessageToDeadLetterQueue` 完成 DLQ 闭环。
