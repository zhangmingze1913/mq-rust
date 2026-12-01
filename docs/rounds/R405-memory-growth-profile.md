# R405 · 长跑内存增长定位：每 broker 1.45GB

> 日期：2026-12-01  
> 结果：600s 采样显示 broker 内存从 28MB 线性涨到 1.45GB；根因是 `TopicState.queues[*].messages` 在内存中保留全部消息。

---

## 1. 采样

| 时间 | broker1 | broker2 | broker3 | CPU |
|---|---|---|---|---|
| 20:44:17（空闲） | 28.0MB | 28.0MB | 28.0MB | <1% |
| 20:45:05 | 51MB | 51MB | 56MB | 120–177% |
| 20:45:50 | 155MB | 155MB | 160MB | 152–195% |
| 20:47:50 | 421MB | 417MB | 429MB | 18–111% |
| 20:55:54 | 1.386GB | 1.25GB | 1.276GB | <2% |
| 20:59:19 | 1.447GB | 1.279GB | 1.316GB | <1% |

600s 结果：`sent=445,952 failed=33,280 p50=214ms p99=35,968ms`。

## 2. 根因

- `BrokerStore::append` 把 `StoredMessage` 克隆进 `TopicState.queues[].messages`；
- 默认 retention 关闭（`--retain-messages/bytes/max-age` 均为 0）；
- 每条消息（body+properties）常驻内存；
- 600s 约 100 万条/3 broker，单 broker ~1.3–1.45GB；
- 9.7GB VM 下三副本接近 4GB，内存压力导致 p99 抖动。

## 3. 关键观察

`read_from_cq` 已经按 CQ offset 从 CommitLog 解码消息，说明 `queue.messages` 对正常消费并非必需。

## 4. 建议

- 正常 `read` 优先走 CQ+CommitLog（已实现），内存队列只保留最近窗口/元数据；
- `max_offset` 改为 CQ 长度或独立计数；
- 保留窗口可配置，默认不再全量驻留；
- 需要一次较大重构，不能在单轮内安全完成。

## 5. 质量门禁

```text
workspace: 130 项通过（代码未变）
```
