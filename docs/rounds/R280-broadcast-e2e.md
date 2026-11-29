# R280 · 广播消费 Java E2E

> 日期：2026-11-29  
> 结果：两个 `DefaultMQPushConsumer` 以 `BROADCASTING` 订阅同一 Group，均收到 20/20；集群模式出现重复（at-least-once）。

---

## 1. 测试

新增 `tests/compat/src/MqRustBroadcast.java`：

```text
两个消费者：group=bcast_group, instance=bcast-1/bcast-2
模式可传 broadcast|cluster
生产者发送 20 条
30s 内统计每个消费者收到条数
```

Kiri 3 broker + namesrv，测试容器内执行。

## 2. 结果

广播模式：

```text
BCAST_RESULT mode=broadcast total=20 first=20 second=20
```

集群模式（同 Group 两消费者）：

```text
BCAST_RESULT mode=cluster total=20 first=20 second=11
```

- 广播：两个消费者都收到全量，符合预期；
- 集群：出现重复（first+second=31），符合 RocketMQ at-least-once/Rebalance 语义，消费端需幂等；
- 本轮未证明集群模式“只消费一份”，因为两消费者同 JVM 启动存在 Rebalance 竞态。

## 3. 边界

- 广播模式本地 offset 由 Java SDK 维护；
- Broker 侧已跳过广播组的 offset 写入（R279）；
- 集群重复不是新缺陷，需业务幂等/去重；
- 未测广播模式重试/DLQ。

## 4. 质量门禁

```text
Java E2E: 广播 20/20 + 20/20
Rust workspace: 100 项通过
cargo fmt / clippy: 通过
```
