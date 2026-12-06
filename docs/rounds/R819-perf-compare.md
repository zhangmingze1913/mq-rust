# R819 · 性能对标（2/…）：mq-rust vs RocketMQ 4.9.8 初版对比

> 日期：2026-12-06
> 计划来源：[38-性能对标规划](../38-性能对标规划.md) 的 S1/S4
> 结果：在 WSL 单机、同客户端下完成首次直接对比；结果写入 [39-性能对标结果](../39-性能对标结果.md)。

---

## 1. 本轮改动

- `tools/mq-bench` 消费端新增 `--batch`（`setPullBatchSize`），默认 100，便于两边同参数；
- 新增 `scripts/bench-rocketmq.sh`：启动真实 Apache RocketMQ 4.9.8 namesrv+broker（temp store、4 队列、ASYNC_FLUSH），用同一压测器跑相同场景；
- `scripts/bench-mqrust.sh` 消费端同步使用 `--batch 100`。

## 2. 对齐后的结果（1 KiB，4 线程，20k 条）

| 引擎 | 发送 TPS | p50 | p99 | p999 | 消费 TPS（20s） |
|---|---|---|---|---|---|
| mq-rust | 3,971 | 636 µs | 3,347 µs | 51,816 µs | 975 |
| RocketMQ 4.9.8 | 3,535 | 663 µs | 5,597 µs | 10,611 µs | 978 |

- 发送同量级（本次 mq-rust 略高，单次样本，需重复）；
- 消费几乎相同 → 瓶颈在客户端 poll 节奏，不是 broker；
- RocketMQ p999 更低，长尾需关注。

补充：同日第二次 RocketMQ 仅发送为 **5,933 TPS**（3,371ms），与首次 3,535 相差 68%，证明单次样本噪声大。

## 3. 关键发现

- 压测器默认（batch=10）会低估消费吞吐；同参数后两边可比；
- LitePullConsumer 的 `poll` 周期决定了消费上限，后续需更大 batch/更多线程才能压出 broker 上限；
- 4.9.8 的启动脚本必须给 namesrv 传 `-c`（listenPort），否则默认 9876——本轮已修正；
- 单次运行方差大（RocketMQ 3.5k vs 5.9k TPS），下一轮改为 3 次 + 热身取中位数。

## 4. 下一步

- R820：每场景 3 次 + 热身，取中位数；补 8 线程、4 KiB、异步发送；
- R821：汇总并给出优化项。
