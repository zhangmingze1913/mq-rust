# R825 · 性能对标（8/…）：服务端发送时延直方图

> 日期：2026-12-06
> 计划来源：R824 的"无法区分客户端/服务端"
> 结果：新增 `/metrics` 直方图并实测；确认 p999 长尾主要来自 broker 侧。测试 328 → 329。

---

## 1. 代码改动

- `metrics.rs`：`mq_broker_send_latency_us` 直方图（桶 100µs–100ms + Inf、sum、count）；
- `server.rs`：SEND_MESSAGE 路径记录处理时延（从进入分支到响应构建完成）；
- 测试：`metrics_gauges.rs::metrics_expose_send_latency_histogram`（发 1 条后断言 `_count 1` 与 `+Inf` 桶）。

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 329 passed / 0 failed
```

## 2. 实测（4 线程，热身 5,000 + 测 20,000）

客户端同次报告：TPS 5,627、p50 472µs、p99 1,960µs、**p999 37,912µs**。

服务端 25,000 样本：

| le | 累计 | 占比 |
|---|---|---|
| 100µs | 14,692 | 58.8% |
| 250µs | 24,447 | 97.8% |
| 500µs | 24,844 | 99.38% |
| 1ms | 24,921 | 99.68% |
| 2.5ms | 24,959 | 99.84% |
| 10ms | 24,976 | 99.90% |
| 25ms | 24,988 | 99.95% |
| 100ms | 25,000 | 100% |

## 3. 结论

- 服务端确有 **约 0.05% 的 10–100ms 离群**（>10ms 24 个、>25ms 11 个）；
- 与客户端 p999=37.9ms 吻合 → 长尾主要来自 broker；
- 下一轮用"禁索引日志 / 关周期 checkpoint"复测定位来源。

## 4. 下一步

- R826：关闭索引日志与周期 checkpoint 的对照实验；若定位则优化并复测。
