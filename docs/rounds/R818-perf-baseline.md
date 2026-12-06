# R818 · 性能对标（1/…）：规划、压测器与 mq-rust 首次基线

> 日期：2026-12-06
> 计划来源：新目标「功能与性能对标 apache/rocketmq，制定性能测试规划并尽量在本机验证」
> 结果：完成 [性能对标规划](../38-性能对标规划.md)、Java 压测器 `tools/mq-bench`、mq-rust 首次基线。

---

## 1. 本轮交付

| 项 | 内容 |
|---|---|
| 规划 | [docs/38-性能对标规划](../38-性能对标规划.md)：同客户端、同机、同数据、热身+多次取中位数 |
| 压测器 | `tools/mq-bench`（Java，官方 rocketmq-client 4.9.8）：`Bench send|consume`，输出 JSON |
| 启动脚本 | `scripts/bench-mqrust.sh`：起 namesrv+broker（4 队列）→ 发送/消费 → 输出 JSON |
| 首次基线 | 见下 |

## 2. mq-rust 首次基线（WSL 单机，4 线程，1 KiB）

```text
send    count=20000 threads=4 async=false  → 6,691 TPS  ok=20000 failed=0
        p50=406us  p99=1,348us  p999=14,295us
consume threads=4 duration=20s             → 848 TPS   ok=17,270
```

## 3. 观察

- 同步发送 6.7k TPS、p99 1.3ms，符合单机单副本预期；
- 消费 848 TPS 明显偏低，需要下一轮定位（LitePullConsumer 拉取批量、长轮询、队列分配）；
- 压测器消费端不再上报时延（避免把"消息年龄"误当消费时延）。

## 4. 下一步

1. R819：排查消费吞吐（pull 批量/长轮询、客户端分配、broker 侧响应）；
2. R820：RocketMQ 4.9.8 同机同客户端跑同一场景；
3. R821：汇总对比与优化项。
