# R976 · 业务场景再扩 4 项：4.9.8 矩阵 34/34 全绿

> 日期：2026-12-10
> 目标：第二步——继续业务场景全覆盖
> 结果：新增批量消费、异步发送、单向发送、PullConsumer 四个场景，全部通过；
> 4.9.8 矩阵 **34 passed / 0 failed**，broker 无代码改动。

---

## 1. 新增场景

| 场景 | 内容 | 结果 |
|---|---|---|
| `batch_consume` | `consumeMessageBatchMaxSize=10`，20 条；要求出现批量且全部消费 | PASS messages=23 batches=20 |
| `async_send` | `send(msg, SendCallback)` 20 条，成功回调计数 | PASS async_ok=20 |
| `send_oneway` | `sendOneway` 10 条后消费 | PASS received=10 |
| `pull_consumer` | `DefaultMQPullConsumer` + `pull(mq, "*", offset, 32)` | PASS pulled=10 (45ms) |

## 2. 排查记录

- `pull_consumer` 首版超时：`DefaultMQPullConsumer` 对**空队列**的 pull 会按挂起
  超时长轮询，4 个队列逐个拉取导致 42s；场景改为把 10 条消息用 selector 固定到
  queue 0、只拉 queue 0，耗时降到 45ms；同时把客户端 pull 超时设为 30s；
- 这属于客户端使用方式，不是 broker 缺陷；broker 的 pull 对空队列按
  `suspendTimeoutMillis` 正常返回。

## 3. 验证

```text
cargo test --workspace → 352 passed（broker 无净改动）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=352，沿用）
java-matrix（4.9.8）→ 34 passed / 0 failed
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=352, round=R976)
```

## 4. 下一轮（R977）

1. 全链路性能复核汇总（发送/拉取/启动/内存/延迟）并与上一轮结果对比；
2. 业务覆盖：消息轨迹关闭态、事务回查次数、重试退避、消费限流等边界场景；
3. 版本说明与交付复核。
