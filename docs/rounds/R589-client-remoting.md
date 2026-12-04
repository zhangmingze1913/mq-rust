# R589 · mq-client：从 stub 到可用的 Remoting 客户端

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M5（客户端能力）
> 结果：`mq-client` 不再是 `send() { Ok(()) }` 的空壳——实现真实 Remoting 请求/响应、NameServer 路由查询、`SEND_MESSAGE_V2` 生产者与 `PULL_MESSAGE` 拉取消费者。测试 176 → 179。

---

## 1. 问题（复评证据）

`crates/mq-client/src/lib.rs`（639 字节）只有：

```rust
pub async fn send(&self, _message: Message) -> Result<()> { Ok(()) }
```

即**“发送成功”但什么都没发**：任何调用方都会静默丢消息；也没有路由查询、拉取、响应码校验。这与“1:1 对标 RocketMQ 客户端能力”差距最大的一项。

## 2. 实现（`crates/mq-client/src/lib.rs`）

### 2.1 传输层

- `invoke(addr, cmd)`：TCP 连接 → `RemotingCommand::encode()`（4 字节总长 + 24 位 header 长）→ 读回一帧 → `RemotingCommand::decode`；整体 3s 超时。
- 请求/响应使用 `mq-protocol` 既有帧编解码，因此与 4.9.8 broker/namesrv 线格式一致。

### 2.2 路由

- `Producer::route` / `Consumer::route`：向首个可用 NameServer 发 `GET_ROUTEINFO_BY_TOPIC(105)`，ext `topic`，body 解析为 `TopicRouteData`（camelCase，已是 4.9.8 格式）；缓存到 `Mutex<Option<_>>`。
- `route_of` 取 `queueDatas[0]` 的写队列数与 `brokerDatas` 中对应 broker 的 `"0"`（master）地址。

### 2.3 生产者

`Producer::send(Message) -> SendResult { msg_id, queue_id, queue_offset }`：

- 组包 `SEND_MESSAGE_V2(310)`，ext 使用 RocketMQ 的**单字母缩写**：`a=producerGroup, b=topic, c=TBW102, d=4, e=queueId, f=sysFlag, g=bornTimestamp, h=flag, i=properties, j=0, k=false, m=false`；
- properties 编码为 `KEY\u{1}VALUE\u{2}`，自动补 `KEYS/TAGS/UNIQ_KEY`；
- 响应码非 0 → `MqError::Protocol`（带 code/remark）；成功则解析 `msgId/queueId/queueOffset`。

### 2.4 消费者

`Consumer::pull(topic, queue_id, offset, max) -> PullResult { next_offset, min_offset, max_offset, messages }`：

- 组包 `PULL_MESSAGE(11)`（consumerGroup/topic/queueId/queueOffset/maxMsgNums/sysFlag/commitOffset/suspendTimeoutMillis）；
- 非 SUCCESS（如 PULL_NOT_FOUND / OFFSET_MOVED）仍回填位点，`messages` 为空；
- 成功时用 `StoredMessage::decode` 循环解析 body（CommitLog 记录格式），得到 msgId/topic/queue/offset/body/properties。

## 3. 测试（+3，均为进程内 fake broker）

| 用例 | 断言 |
|---|---|
| `producer_sends_v2_request` | 收到 code=310、`a/b/e` 正确、properties 含 `KEYS\u{1}k1` 与 `TAGS\u{1}tag1`、body=`hello`；返回值 `msgId/queueId/queueOffset` 与响应一致 |
| `producer_resolves_route_from_namesrv` | 先向 fake namesrv 发 105 取路由，再向路由中的 fake broker 发送成功 |
| `consumer_pulls_and_decodes_messages` | 响应 body 含 2 条 CommitLog 记录 → 解出 2 条消息，`next_offset=2`、body 分别 `one/two` |

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 179 passed / 0 failed
```

## 4. 未覆盖（客户端后续）

| 项 | 说明 |
|---|---|
| 失败重试/故障转移 | 单次调用、无 broker 切换/重试策略 |
| 批量/事务/延迟消息 | 仅普通消息（310） |
| 消费者组语义 | 无 heartbeat、无 offset 持久化/负载均衡（调用方自己保存 offset） |
| 与真实 broker 联调 | 仅 fake broker；真实 broker/Java 客户端互操作需容器/JDK |
| 连接复用与并发 | 每次请求新建连接；生产需要连接池 |
| ACL | 未实现签名（broker 开启 ACL 时会 401） |

## 5. 下一步

- R590：用真实 `mq-broker` 进程跑 `mq-client` 端到端（Rust 内集成测试：启动 broker + namesrv，client 发送/拉取/校验），或补客户端重试与连接复用。
