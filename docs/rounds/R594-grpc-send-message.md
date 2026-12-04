# R594 · 5.x gRPC 数据面起步：`MessagingService.SendMessage`

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M6（G18）
> 结果：`apache.rocketmq.v2.MessagingService.SendMessage` 首次可用——vendor 上游 proto 子集（字段号与 `apache/rocketmq-apis` 一致）、`tonic-build` 生成代码、与 Admin 同端口提供服务；gRPC 写入的消息可被 Remoting 拉取读到。测试 184 → 185。

---

## 1. 背景

审计（`audit-2026-12-protocol.md`）指出：gRPC 只有自研 `mqrust.admin.v1` 的 6 个方法，`apache.rocketmq.v2.MessagingService` 0/17——5.x SDK 完全无法接入。本轮从最核心的 `SendMessage` 起步。

## 2. 实现

### 2.1 Proto 子集（`crates/mq-broker/proto/messaging_min.proto`）

字段号、名称、枚举值全部取自上游 `apache/rocketmq-apis` 的 `definition.proto` / `service.proto`（本轮通过 apache.googlesource 取得原文核对）：

| 消息 | 字段 |
|---|---|
| `Message` | `topic=1`(Resource)、`user_properties=2`、`system_properties=3`、`body=4` |
| `SystemProperties` | `tag=1`、`keys=2`、`message_id=3`、`body_digest=4`、`body_encoding=5`、`message_type=6`、`born_timestamp=7`、`born_host=8`、…、`queue_id=13`、`queue_offset=14` |
| `SendMessageRequest` | `messages=1` |
| `SendResultEntry` | `status=1`、`message_id=2`、`transaction_id=3`、`offset=4` |
| `SendMessageResponse` | `status=1`、`entries=2` |
| `Code` | `OK=20000`、`BAD_REQUEST=40000`、`ILLEGAL_TOPIC=40002`、`INTERNAL_SERVER_ERROR=50001` 等 |

### 2.2 构建

- `crates/mq-broker/build.rs`：`tonic_build` 编译 `proto/messaging_min.proto`（客户端 + 服务端）；需要 **protoc**（`apt install protobuf-compiler`，本轮在 WSL 安装 3.21.12）。
- 新增依赖：`prost-types = "0.13"`（well-known `Timestamp`/`Duration`）、`[build-dependencies] tonic-build = "0.12"`；`Cargo.lock` 更新 12 个包。

### 2.3 服务（`crates/mq-broker/src/grpc.rs`）

- `pub mod messaging { include!(concat!(env!("OUT_DIR"), "/apache.rocketmq.v2.rs")); }`，并 `#[allow(clippy::result_large_err)]`（tonic 生成代码在 `-D warnings` 下会报该 lint）。
- `MessagingSvc::send_message`：
  - topic 为空 → 该条 entry `ILLEGAL_TOPIC(40002)`，RPC 本身仍成功（符合上游 per-entry 语义）；
  - `message_id` 为空则客户端生成 `UNIQ_KEY`，否则沿用客户端 ID；
  - properties 编码为 RocketMQ 格式：`user_properties` + `TAGS` + `KEYS` + `UNIQ_KEY`；
  - `born_timestamp` 取 proto Timestamp（秒+纳秒转毫秒），缺省用当前时间；
  - `store.append` 成功后返回 `message_id` 与 `queue_offset`，失败返回 `INTERNAL_SERVER_ERROR` + 原因。
- 与 `AdminServer` 同时注册在 `--grpc-listen`（明文与 TLS 两条路径都加）。

## 3. 测试（+1）

`grpc_send_message_stores_the_message`（真实 broker 进程 + 生成的 tonic 客户端）：
1. `--grpc-listen` 启动 broker；
2. `SendMessage` 一条带 tag/keys/user_properties 的消息 → 顶层 `Status.OK`、entry `Status.OK`、`message_id=grpc-client-id-1`、`offset>=0`；
3. 缺 topic 的消息 → entry `ILLEGAL_TOPIC`；
4. 用 `mq-client` 的 **Remoting pull** 读回同一条消息：body=`grpc-hello`、properties 含 `TAGS\u{1}blue` 与 `region\u{1}east`——验证 gRPC 与 Remoting 共用同一存储路径。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 185 passed / 0 failed
```
过程中出现的 `mq-tc::three_node_persistent_restart` 失败是并行编译下的选举超时抖动，重跑通过（与本次改动无关）。

## 4. 未覆盖（G18 剩余）

| 项 | 说明 |
|---|---|
| 其余 RPC | ReceiveMessage（服务端流）、AckMessage、ChangeInvisibleDuration、QueryAssignment、QueryRoute、Heartbeat、EndTransaction、NotifyClientTermination、Telemetry、ForwardMessageToDeadLetterQueue 等 |
| 消费语义 | 不可见时长/重试/ReceiptHandle 未实现，ReceiveMessage 无法正确投递 |
| 认证 | 未实现 5.x 签名头 `x-mq-authorization` |
| 5.x SDK 冒烟 | 需要 JDK/容器；本轮只有 Rust 生成的 tonic 客户端 |
| 构建要求 | 新增 protoc 依赖（CI/镜像需安装 `protobuf-compiler`） |

## 5. 下一步

- R595：`ReceiveMessage`（服务端流）+ `AckMessage` 最小闭环（含 receipt handle 与不可见时长），把 5.x 简单消费链路打通；随后 `QueryRoute`/`Heartbeat`。
