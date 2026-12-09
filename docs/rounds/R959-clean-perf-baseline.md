# R959 · 干净环境性能基座与 A/B 流程

> 日期：2026-12-09
> 目标：每次用干净环境全面测性能，定位可优化代码，A/B 验证后再改
> 结果：新增 `scripts/perf-clean.sh` 与阶段指标；3 个候选优化 A/B 均未超噪声，已回退；基线记录于 docs/53。

---

## 1. 新增工具

- `scripts/perf-clean.sh`：release 构建 + 每个 case 全新 namesrv/broker/store + root 下 drop_caches，
  3×异步、同步、发送+消费，输出 `/tmp/perf-clean-summary.txt`；
- `scripts/bench-mqrust.sh`：`BENCH_METRICS=1` 时打印 `/metrics` 阶段计数与 `/raft/state` store 分解；
- A/B 方法：HEAD 三文件导出到 `/tmp/mq-base` 构建基线，base/new 交替 3 次取中位数。

## 2. 基线（R959）

| 场景 | 结果 |
|---|---|
| 异步 ×3 | 12,293 / 12,500 / 12,780 TPS |
| 同步 | 7,666 TPS（p99 1,617µs，p999 21,421µs） |
| 消费 | 974 TPS（19,988/20,000） |

阶段：parse 4.6µs / append 106µs（4 线程）/ post 7.9µs；单线程 append 40.3µs → 跨线程放大。

## 3. 候选优化 A/B（均回退）

| 候选 | 基线中位 | 候选中位 | 结论 |
|---|---|---|---|
| commitlog writer 合并（append_batch） | 11,940 | 10,571 | 回退 |
| index-log 异步 | 12,195 | 12,539 | +2.8%，噪声内，不默认开 |
| writer 回复通道 0→1 | 10,995 | 9,029 | 回退 |

见 [docs/53](../53-性能基准与优化.md) §4。

## 4. 说明

- 宿主相邻运行波动 ±20%，小于该幅度的改动无法判定；A/B 必须交替多轮；
- 非 raft 单机 append 的 store 相位计数尚未记录（`/raft/state` 中为 0），下一轮补；
- 无生产代码变更（候选已回退），测试仍 350 项。

## 5. 验证

```text
cargo test --workspace → 350 passed / 0 failed（Rust 无变更）
acceptance.sh quick → 350（本轮无 Rust 变更，沿用 R958 绿）
docs consistency → OK (tests=350, round=R959)
```
