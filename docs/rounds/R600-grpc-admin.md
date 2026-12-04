# R600 · 5.x gRPC Admin 服务（4/16 RPC）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：新增上游 `apache.rocketmq.v2.Admin` 服务，实现 `AdminSendMessage`、`DescribeTopicStatus`、`GetTopicRoute`、`GetProxyRuntimeStats`；与内部 admin、MessagingService 同端口共存。测试 190 → 191。

---

## 1. 上游契约（取自 `apache/rocketmq-apis` admin.proto，protodoc 核对）

Admin 共 16 个 RPC。本轮实现 4 个，字段号逐项对齐：

| RPC | 请求/响应字段 |
|---|---|
| `AdminSendMessage` | `topic=1, tag=2, key=3, body=4, user_properties=5, system_properties=6` → `status=1, message_id=2` |
| `DescribeTopicStatus` | `topic=1` → `status=1, topic_message_type=2, description=3, create_timestamp=4, tags=5` |
| `GetTopicRoute` | `topic=1, network_type=2, protocol_type=3, stream_request_type=4, client_address=5` → `status=1, topic_route_data=2` |
| `GetProxyRuntimeStats` | 空请求 → `status=1, proxy_name=2, version=3, in_tps=4, out_tps=5, connections=6, producers=7, consumers=8` |

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

- 新增 `MessagingAdminSvc { store, advertise }`，实现生成 trait `messaging::admin_server::Admin`（别名 `MqAdmin` 以免与内部 `Admin` 冲突）。
- `AdminSendMessage`：校验 topic/body，生成 `UNIQ_KEY`，把 tag/key/user_properties 编码进 RocketMQ properties，写入同一 `BrokerStore`，返回 `message_id`。
- `DescribeTopicStatus`：topic 空 → `ILLEGAL_TOPIC`；否则 `topic_message_type=NORMAL`（当前 broker 不区分 topic 类型），`create_timestamp/description/tags` 留空（未持久化）。
- `GetTopicRoute`：复用 `mq_protocol::route::TopicRouteData::single_broker("DefaultCluster", advertise, advertise, queue_nums)` 序列化为 JSON 字符串（与 NameServer 路由同格式）。
- `GetProxyRuntimeStats`：`proxy_name=advertise`、`version=CARGO_PKG_VERSION`；TPS/连接数暂填 0（指标系统未提供滑动窗口）。
- 三个服务（内部 Admin、MessagingService、上游 Admin）注册到同一 `--grpc-listen`（明文与 TLS 两条路径）。

## 3. 测试（+1）

`grpc_admin_service_queries_and_sends`（真实 broker 进程）：
1. `GetProxyRuntimeStats` → `OK`、`version` 非空、`proxy_name == 127.0.0.1:<remoting>`；
2. `AdminSendMessage(body=admin-hello, tag=console, key=k-admin)` → `OK` 且 `message_id` 非空；
3. Remoting 拉取到该消息（body、`TAGS\u{1}console` 正确）；
4. `DescribeTopicStatus` → `OK`、`topic_message_type=NORMAL`；空 topic → `ILLEGAL_TOPIC`；
5. `GetTopicRoute` → `OK`、JSON 含 `"brokerDatas"` 与本 broker 地址。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 191 passed / 0 failed
```

## 4. 未覆盖（Admin 12/16 待做）

| 类别 | RPC |
|---|---|
| 订阅/消费组 | `ListSubscription`、`DescribeSubscription`、`DeleteSubscription`、`DescribeGroupAccumulation`、`ListConsumerConnection`、`GetConsumerRunningInfo`、`ResetGroupOffset` |
| 消息诊断 | `QueryMessage`、`QueryTimeSpan`、`VerifyMessage` |
| 运维 | `ChangeLogLevel`、`PrintThreadStackTrace` |
| 指标真实性 | `in_tps/out_tps/connections/producers/consumers` 恒 0；需接入 metrics 滑动窗口与连接表 |
| 认证 | 5.x 签名头未校验 |

## 5. 下一步

- R601：`DescribeGroupAccumulation` + `ListSubscription`（把消费 lag/订阅关系接到现有 offsets 与 subscriptions 表），或 `QueryMessage`（复用 IndexFile 查询）。优先消费可观测性。
