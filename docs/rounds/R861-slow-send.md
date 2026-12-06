# R861 · 慢请求分段归因：append 阶段的全局停顿

> 日期：2026-12-06
> 计划来源：R860 的"服务端 >10ms 事件主导 p999"
> 结果：新增 opt-in 慢请求日志；一次运行捕获 17 条 >10ms，**全部由 append 阶段主导（≥99.7%）**，且队列均匀、同时间戳并发 → 全局 append 停顿。

---

## 1. 实现（默认关闭，零开销）

- `MQ_SLOW_SEND_LOG_MS=<n>`：SEND 总时延 ≥ n ms 时 `tracing::warn!` 输出
  `topic/queue_id/total_us/parse_us/append_us/post_us`；
- 阶段值来自 R844 的计时点（parse/append/post），不新增采样开销。

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
```

## 2. 实测（1 KiB、4 线程、20k、预热 5k、阈值 10ms）

```text
TPS 6,590；p50 431µs、p99 1,404µs、p999 23.0ms
慢请求 17 条（0.068%）
append 占比：17/17 主导；min/avg/max = 99.68% / 99.9% / 99.96%
append 时延 14.3–63.2ms（avg 44.1ms）
队列分布 q0=3 q1=4 q2=5 q3=5（均匀）
时间戳：多条同毫秒（12.021774Z 3 条、13.043814Z 2 条…）
```

## 3. 结论

- 慢请求**全部由 append 阶段主导**，parse/post 可忽略；
- 队列均匀排除"单队列锁"；同时间戳并发指向**全局 append 停顿**（写线程/IO/宿主调度）；
- p999 的归因从"环境+JVM"收紧为"append 阶段偶发全局停顿"；最终归因需裸机 + IO 隔离。

## 4. 文档

- [docs/39 §21](../39-性能对标结果.md)；
- docs/36 §9 的 p999 行补充该归因。

## 5. 下一步

- R862：维护/轮换回归；或评估在 append 前降低同步写（但 R831 已证明 audit/trace 不是主因）。
