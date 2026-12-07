# R876 · 热路径清理：慢请求开关的阈值缓存

> 日期：2026-12-07
> 计划来源：R861 的 `log_slow_send` 在每个 SEND 上查环境变量
> 结果：改为 `OnceLock` 进程内缓存；语义不变；A/B 因宿主漂移不可信，不作性能结论。

---

## 1. 改动

```rust
fn slow_send_threshold_us() -> u64 {
    static THRESHOLD_US: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *THRESHOLD_US.get_or_init(|| std::env::var("MQ_SLOW_SEND_LOG_MS")...)
}
```

- 默认（未设置）路径不再每请求查询/解析环境变量；
- 该变量本就不支持运行中修改，语义不变。

## 2. 验证

```text
WSL Ubuntu 24.04 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
```

A/B 测量（异步 3 次）：改前中位 11,779 TPS；改后 9,137 TPS，但同批次 bench 耗时整体上升约 30%（宿主状态变化），**不作为性能证据**；本改动按"默认路径零环境查询"保留。

## 3. 结论

- 这是热路径清理而非性能优化承诺；
- 慢请求日志的行为与阈值解析规则不变。

## 4. 下一步

- R877：轮换回归（quick/full）确认改动无影响。
