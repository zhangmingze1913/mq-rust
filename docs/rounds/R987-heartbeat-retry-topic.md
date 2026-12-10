# R987 · 心跳创建 %RETRY% 主题 + tag_hash 性能复核（361 项）

> 日期：2026-12-11
> 目标：对照 `ClientManageProcessor` 补齐心跳行为；复核 tag_hash 开销。
> 结果：心跳注册消费组时自动创建 `%RETRY%<group>`（对齐上游）；tag_hash 同批 A/B **中性**；
> 测试 360 → **361**。

---

## 1. 心跳行为对齐

4.9.8 `ClientManageProcessor.heartBeat` 在注册消费者时调用
`createTopicInSendMessageBackMethod("%RETRY%"+group, retryQueueNums, ...)`，
保证客户端随后可以 pull 重试队列。

mq-rust 之前只在真正发送重试消息时才创建该主题；由于 R983 起 pull 未创建主题返回
`TOPIC_NOT_EXIST`，新消费组在启动阶段会收到该错误（客户端可容忍但产生告警）。

实现：心跳处理里对每个 consumer group 检查并创建 `%RETRY%<group>`（`store.create_topic`）。

测试：`invalid_queue.rs::heartbeat_creates_retry_topic_for_consumer_group`——发送 HEART_BEAT
后 pull `%RETRY%retry-create-group`，断言不是 `TOPIC_NOT_EXIST` 而是 `PULL_NOT_FOUND`
（主题已建、队列为空）。

## 2. tag_hash 性能复核（R985 的 CQ tagsCode）

同批交替 A/B（48 连接 × 64 在途、预热 20k、200k 条），baseline = R984 代码（tag_hash=0）：

| 对 | base（tag_hash=0） | cand（Java tagsCode） |
|---|---|---|
| 1 | 120,855 TPS / 6.35s | 108,763 TPS / 7.02s |
| 2 | 101,069 / 8.13s | 99,858 / 8.14s |
| 3 | 100,967 / 8.09s | 101,685 / 8.13s |
| 中位 | 101,069 | **101,685（+0.6%，噪声内）** |

broker CPU/200k 基本一致（8.1s vs 8.1s）→ tagsCode 计算的属性扫描开销不可测。

## 3. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R987)
```

## 4. 下一轮（R988）

1. 对比 Broker2Client（NOTIFY_CONSUMER_IDS_CHANGED/GET_CONSUMER_RUNNING_INFO 等）差异；
2. 继续业务边界（事务回查次数、消费限流）与矩阵扩展；
3. 性能与文档同步（含本轮 A/B 数据归档）。
