# R456 · apply 分段对账：persist 55%、register 21%、index 15%

> 日期：2026-12-02  
> 结果：`phase_batches` 与 `apply_batches` 均为 213，五段之和 16.26M 对 `apply_micros` 16.62M，缺口 2%；commitlog persist 是最大头。

---

## 1. 60s

```text
sent=54,528
failed=0
received=54,528
p50=518ms
p99=3,542ms
```

## 2. leader 分段

| 阶段 | µs | 占比 |
|---|---|---|
| persist | 9,150,978 | 55% |
| register | 3,554,414 | 21% |
| index（批量索引） | 2,475,761 | 15% |
| cq | 635,517 | 4% |
| dedup | 449,023 | 3% |
| 其它 | ~360,000 | 2% |
| **合计** | **16,262,000** | |
| apply_micros | 16,619,270 | |

follower 同样以 persist 为主（12.6M / 19.8M，63%）。

## 3. 结论

- 统计缺口从 R454 的 37M 降到约 0.36M，`phase_batches=apply_batches=213`；
- 缺口主要是 R454 未计的批量索引段；
- **commitlog persist 占 55–63%**，是下一步主攻；
- register（含 IndexFile）21%，批量索引 15%，CQ/dedup 合计 7%。

## 4. 后续

- 评估 CommitLog 写合并/mmap 写；
- 评估 IndexFile 批量 put；
- 当前 60s p50 518ms，环境仍慢。

## 5. 质量门禁

```text
workspace: 134 项通过（代码未变）
```
