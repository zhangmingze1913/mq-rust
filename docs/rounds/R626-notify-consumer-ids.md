# R626 · `NOTIFY_CONSUMER_IDS_CHANGED(40)` 重平衡通知

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G5（R623 复核 P2）
> 结果：补上请求码常量 40 与服务端出站通知：消费者加入/退出组时，broker 向组内其它消费者推送 `NOTIFY_CONSUMER_IDS_CHANGED`。测试 225 → 226。

---

## 1. 上游语义（4.9.8 `ConsumerManager`）

- 消费者 `HEART_BEAT` 注册到 broker 后，若该 group 的 client 集合变化，broker 向**同组其它连接**发送 oneway 请求：
  - code `NOTIFY_CONSUMER_IDS_CHANGED = 40`；
  - ext `consumerGroup=<group>`；
- 消费者收到后触发 rebalance（重新分配队列）；
- 消费者 `UNREGISTER_CLIENT` 时同样通知剩余成员。

## 2. 实现

### 2.1 常量（`crates/mq-protocol/src/lib.rs`）

```rust
pub const NOTIFY_CONSUMER_IDS_CHANGED: i32 = 40;
```

### 2.2 连接注册表（`crates/mq-broker/src/connections.rs`）

新增 `ConsumerConnections`（与 `ProducerConnections` 同风格）：

- `register(group, client_id, sender) -> bool`：返回该 `(group, client_id)` 是否**首次出现**；
- `remove_client(client_id) -> Vec<group>`：移除并返回其所属组；
- `others(group, client_id)`：返回同组其它成员的 `UnboundedSender`。

`BrokerConfig` 增加 `consumers: Arc<ConsumerConnections>`，`main.rs` 初始化。

### 2.3 通知点（`crates/mq-broker/src/server.rs`）

- `HEART_BEAT`：解析 `consumerDataSet` 后登记连接；若首次出现，构造 code 40 请求（ext `consumerGroup`）并推送给 `others(group, client_id)`；
- `UNREGISTER_CLIENT`：`remove_client` 返回所属组，逐组向剩余成员推送 code 40。

## 3. 测试（+1，`tests/notify_consumer_ids.rs`）

真实 broker + 两条 Remoting 连接：

1. A 发送 `HEART_BEAT(client-a, notify-group)` → 仅收到自身心跳响应（无通知）；
2. B 发送 `HEART_BEAT(client-b, 同组)` → B 收到响应后，**A 收到 code 40** 且 `consumerGroup=notify-group`；
3. B 发送 `UNREGISTER_CLIENT(client-b)` → B 收响应，**A 再次收到 code 40**。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 226 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 断连清理 | 只有显式 `UNREGISTER_CLIENT` 会移除并通知；TCP 断开后的 channel 仍留在表里（send 失败被忽略） |
| gRPC 消费者 | `MessagingSvc` 的 gRPC 客户端未纳入 code 40 通知（它们走 `Heartbeat`/`Telemetry`，无 Remoting 通道） |
| 通知内容 | 只带 `consumerGroup`，与 4.9.8 一致（不含完整 client 列表） |
| 幂等去重 | 同一连接重复心跳同一 `(group, client_id)` 不会再次通知（已通过 `is_new` 保证） |

## 5. 下一步

- R627：锁与顺序消费的联动校验（`PULL_MESSAGE` 检查 `LOCK_BATCH_MQ` 归属），或转 5.x SDK 冒烟 / 容器矩阵。也可补断连时的消费者清理（连接关闭回调）。
