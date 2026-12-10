# R989 · 业务边界场景：消费限流与消费者退出重平衡（38/38）

> 日期：2026-12-11
> 目标：补充消费侧边界场景。
> 结果：新增 `consume_throttle`、`consumer_rebalance_after_quit` 两个场景，
> 4.9.8 矩阵 **38 passed / 0 failed**；broker 无代码改动。

---

## 1. 新增场景

| 场景 | 配置 | 结果 |
|---|---|---|
| `consume_throttle` | `pullThresholdForQueue=1`、`pullBatchSize=2`、`consumeMessageBatchMaxSize=2`，30 条 | PASS received=30（282ms） |
| `consumer_rebalance_after_quit` | 同组两个消费者，发送 20 条后关闭其中一个，剩余消费者须消费全部 | PASS consumed=20（2.1s） |

两个场景分别验证：
- 极低拉取阈值/批量下不会丢消息或卡死（流控路径可用）；
- 消费者退出后 `NOTIFY_CONSUMER_IDS_CHANGED` 重平衡能把队列重新分配并消费完剩余消息。

## 2. 验证

```text
cargo test --workspace → 361 passed（broker 无净改动）
acceptance.sh quick → 全 PASS（TOTAL=361，沿用 R988）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R989)
```

## 3. 下一轮（R990）

1. 对照 `AdminBrokerProcessor` 未覆盖分支（console/CLI 语义）；
2. 性能复核（启动/发送/拉取）与文档汇总；
3. 业务矩阵继续扩展（事务回查、重试退避等）。
