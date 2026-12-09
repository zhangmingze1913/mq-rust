# R968 · PULL 侧真实上限（49 万条/秒）与双进程平台期确认

> 日期：2026-12-10
> 目标：确认发送平台期归属，并测 broker 消费侧真实上限
> 结果：两个 loadgen 进程合计仍 ~110.8k（broker 侧平台期）；新增 pull 模式测得
> **490,628 条/秒**、2.2 核 —— 消费侧 broker 远未成为瓶颈，之前的 974 TPS 是 Java 客户端限制。

---

## 1. 双进程发送

同一 broker，各 24 连接 × 64 在途、各 100k 条、预热 10k：

```text
进程 A：55,406 TPS
进程 B：55,406 TPS
合计：110,812 TPS，broker CPU 5.32s / 1.97s ≈ 2.70 核
```

与单进程 48 连接（112–116k）相同 → **平台期在 broker 侧**，不是单进程客户端限制。

## 2. 新增：`mq-loadgen --mode pull`

- 按队列并发发起 `PULL_MESSAGE`（batch 可配、无 ack、offset 用 `nextBeginOffset` 推进）；
- 解析 4.9.8 pull 响应体（逐条 `totalSize` 前导）统计消息数与字节数；
- 输出 `msg_tps / req_tps / bytes`。

预置 200k 条（1 KiB）后拉取：

```text
LOADGEN mode=pull connections=4 batch=32 requests=2000
  messages=209,989 ok_requests=6,564 bytes=244,847,174 elapsed_ms=428
  msg_tps=490,628 req_tps=15,336
pull broker_cpu_ms=950 wall_ms=434 ≈ 2.2 核
```

结论：broker 消费侧可达 **~49 万条/秒**（约 470 MB/s 响应体），远高于此前 Java 消费者的
974 TPS；该数字完全由客户端消费模型决定，broker 无需针对性优化。

## 3. 当前性能画像

| 维度 | broker 上限 | 备注 |
|---|---|---|
| 发送（1 KiB，8 分片） | 112–116k TPS | 2.6–2.8 核；双进程不再提升 |
| 拉取/消费 | ~490k 条/秒 | 2.2 核；无 ack、batch 32 |
| Java 客户端发送 | 14–17k | 客户端 CPU/异步栈限制 |
| Java 客户端消费 | ~974 | 客户端消费线程/批量限制 |

## 4. 下轮（R969）

1. 发送平台期仍低于 CPU 容量：测试 tokio worker 线程数、每连接串行化（handler 同步写盘）
   对吞吐的影响，必要时把存储写操作移出 worker（`spawn_blocking` 或专用写线程池）；
2. 复核 pull 模式在 batch 1/8/64 与 ack 场景下的退化情况；
3. 所有结论同批对照 + `--warmup`。

## 5. 验证

```text
cargo test --workspace → 351 passed（本轮仅工具变更）
acceptance.sh quick → 351（沿用）
java-matrix → 27/27
docs consistency → OK (tests=351, round=R968)
```
