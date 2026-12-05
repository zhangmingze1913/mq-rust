# R701 · 315/317 分钟窗口统计（对齐 4.9.8 口径）

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 建议 1（分钟窗口统计）
> 结果：315 的 `tps`/`avgpt` 与 317 的 `consumeTps` 改为 **最近 60 秒滑动窗口** 计算，不再是启动以来平均。测试保持 279。

---

## 1. 实现

- 新增 60 秒窗口：
  - `PRODUCED_WINDOW: HashMap<topic, VecDeque<(Instant, latency_ms)>>`；
  - `CONSUMED_WINDOW: HashMap<(group, topic), VecDeque<(Instant, latency_ms)>>`；
  - 写入时 push，读取时裁剪超过 60s 的条目；
- 315：
  - `tps = 窗口内条数 / 60`；
  - `avgpt = 窗口内延迟总和 / 条数`（无样本为 0）；
- 317：`consumeTps = 窗口内该 group/topic 条数 / 60`；
- 原 315/317 的"启动以来平均"逻辑与不再使用的 helper（`STATS_STARTED`、`produced_count`、`consumed_count`、`avg_produce_ms`、`avg_consume_ms`）已删除。

## 2. 测试

`admin_topics.rs::stats_report_real_tps_after_send_and_pull` 仍通过：
- 发送 2 条后 315 `statsMinute.tps > 0`、`avgpt` 为数值；
- PULL + 注册 group 后 317 `consumeTps > 0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 279 passed / 0 failed
```

## 3. 口径说明

| 项 | 说明 |
|---|---|
| 窗口 | 最近 60 秒（滑动） |
| tps | 窗口条数 ÷ 60（每秒平均） |
| avgpt | 窗口内 append/pull 耗时均值（毫秒） |
| 空窗 | 0 |

与 4.9.8 `MomentStatsItem` 的"最近一分钟"语义一致；仍不含网络耗时。

## 4. 下一步

- R702：TraceView 专用读取接口，或 lazy 周期 checkpoint。
