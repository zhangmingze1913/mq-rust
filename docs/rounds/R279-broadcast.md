# R279 · 广播消费模式基础支持

> 日期：2026-11-29  
> 结果：Broker 记录 ConsumerGroup 的 `messageModel`；广播组不再写 Broker 端 offset，偏移由客户端本地维护。尚未跑 Java SDK 广播 E2E。

---

## 1. 实现

- `BrokerStore` 增加 `consumer_models: group -> model`；
- `register_consumer_model` / `is_broadcast_consumer`；
- HEART_BEAT 解析 `consumerDataSet[].messageModel`：
  - `BROADCASTING` / `CLUSTERING`；
- `UPDATE_CONSUMER_OFFSET`：
  - 集群模式：照常持久化；
  - 广播模式：跳过写入（偏移由客户端本地保存）。

## 2. 测试

新增 `broadcast_consumer_model_is_tracked_per_group`：

```text
g1 BROADCASTING -> true
g2 CLUSTERING   -> false
```

```text
workspace: 100 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仅实现 Broker 侧模型识别与 offset 跳过；
- 广播模式的 Rebalance、本地 offset 文件、每个消费者全量投递仍由 Java SDK 客户端完成；
- 尚未用 Java `DefaultMQPushConsumer` 设置 `MessageModel.BROADCASTING` 做 E2E；
- 消费重试/DLQ 在广播模式下的行为未单独验证。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（100 项）
```
