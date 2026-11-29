# R265 · Group Commit 评估

> 日期：2026-11-29  
> 结果：`--group-commit` 300s 431,616/4,352、p50 165ms、p99 1.26s；p99 最佳，吞吐低于 R262。

---

## 1. 配置

```text
broker 启动加 --group-commit
writer 聚合最多 64 个写任务
其余同 R262（默认日志、批量追加、CQ 批量）
```

## 2. 结果

```text
60s:  sent=120,320 failed=512 p50=257ms p99=525ms
300s: sent=431,616 failed=4,352 p50=165ms p99=1.26s
```

对比：

| 配置 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| R262 300s | 541,952 | 3,584 | 182ms | 1.62s |
| R263 300s | 557,056 | 4,096 | 184ms | 1.96s |
| Group commit 300s | 431,616 | 4,352 | 165ms | 1.26s |

## 3. 结论

- group commit 降低 p50/p99（165ms/1.26s）；
- 吞吐低于 R262/R263，可能受批聚合等待影响；
- 适合低延迟优先场景，不建议默认开启；
- 保持可选 `--group-commit`。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```
