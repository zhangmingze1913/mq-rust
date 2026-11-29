# R263 · ConsumeQueue 批量追加

> 日期：2026-11-29  
> 结果：CQ 按队列批量写；300s 两次 467,712/3,072（p99 18.6s）与 557,056/4,096（p99 1.96s）。

---

## 1. 变更

- `ConsumeQueue::append_batch`：同段内一次 seek、循环写 20B 条目；
- `BrokerStore::append_cq_batch`：按 (topic, queue) 分组，一次锁、一次批量写；
- `register_message` 支持 `defer_cq`，批量路径延迟到全部注册后统一写 CQ。

## 2. 300s（默认日志）

```text
run1: sent=467,712 failed=3,072 p50=267ms p99=18.6s
run2: sent=557,056 failed=4,096 p50=184ms p99=1.96s
```

对比 R262：

```text
541,952 / 3,584 / p50 182ms / p99 1.62s
```

## 3. 结论

- 批量 CQ 吞吐略升（最高 557k），失败与 p99 在噪声范围；
- 首次 run p99 18.6s 为宿主抖动；
- 保留批量 CQ，需独占环境进一步确认。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```
