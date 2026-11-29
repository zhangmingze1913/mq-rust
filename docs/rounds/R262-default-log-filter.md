# R262 · 默认日志过滤优化

> 日期：2026-11-29  
> 结果：默认 `warn,mq_broker=info,mq_namesrv=info`，300s 541,952 发送、3,584 失败、p50 182ms、p99 1.62s，为当前最佳。

---

## 1. 变更

`mq-observability::init_tracing` 默认 EnvFilter：

```text
warn,mq_broker=info,mq_namesrv=info
```

- 关闭 openraft 等依赖库的 INFO 日志；
- 保留 broker/namesrv 启动与关键 info；
- `RUST_LOG` 仍可覆盖。

## 2. 300s

```text
2P/4C 300s: sent=541,952 failed=3,584 received=544,257
p50=182ms p99=1.62s
```

对比：

| 配置 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| 默认 INFO（R259） | 231,424 | 14,848 | 199ms | 17.2s |
| 批量追加（R260） | 415,744 | 7,424 | 199ms | 5.88s |
| 默认 warn + 批量追加 | **541,952** | **3,584** | **182ms** | **1.62s** |

## 3. 结论

- 关闭 openraft INFO 日志显著降低 300s 尾段开销；
- 吞吐提升约 30%，失败下降约 52%，p99 降至 1.62s；
- 默认配置更接近生产性能。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```
