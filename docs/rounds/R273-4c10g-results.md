# R273 · 4C10G 全链路压测

> 日期：2026-11-29  
> 结果：Kiri 4C/10G，60s 124,160/256、p50 224ms、p99 627ms；300s 435,968/7,424、p50 191ms、p99 7.87s。

---

## 1. 环境

```text
Kiri WSL: 4 CPU / 9.9GB
k3s 已停止
3 broker Raft + namesrv
2P/4C batch256
默认日志、批量追加、CQ 批量
```

## 2. 结果

60s（fresh）：

```text
sent=124,160 failed=256 received=124,160
p50=224ms p99=627ms
```

300s：

```text
sent=435,968 failed=7,424 received=444,928
p50=191ms p99=7.87s
```

## 3. 对比 2C8G

| 环境 | 时长 | sent | failed | p50 | p99 |
|---|---|---|---|---|---|
| 2C/8G batch128 | 300s | 333,312 | 1,152 | 143ms | 20.75s |
| 4C/10G batch256 | 300s | 435,968 | 7,424 | 191ms | 7.87s |

## 4. 结论

- 4C 相比 2C 吞吐提升约 31%，p99 明显改善；
- 300s 尾段仍有失败，需背压；
- 60s 峰值约 124k（2,070 msg/s）。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```
