# R332 · 快照阈值 + 路由修复后 300s/600s

> 日期：2026-11-30  
> 结果：快照只在 applied index 前进 100k 后触发，避免每 30s 重复快照；路由修复后 300s 559,616 条，600s 仍退化。

---

## 1. 变更

```text
每 snapshot_interval:
  if !leader: continue
  applied = metrics.last_applied.index
  if applied < last_snapshot + 100_000: continue
  snapshot()
```

- 避免状态未变时每 30s 重复快照；
- 快照仍用于清理 `raft.log`。

## 2. 300s

```text
sent=559,616
failed=27,392
received=581,376
p50=112ms
p99=18,562ms
```

吞吐高于 R325 的 398,336，但 p99 更高。

## 3. 600s

```text
sent=276,480
failed=37,120
received=328,928
p50=451ms
p99=371,018ms
```

仍出现断崖；namesrv 日志显示路由在 broker1/broker2 间切换，疑似 leader 抖动。

## 4. 判断

- 路由跟随 leader 已生效；
- 300s 吞吐提升；
- 600s 的 p99 371s 表明长时间阻塞/选举，需进一步分析 leader 稳定性与快照阻塞。

## 5. 质量门禁

```text
workspace: 115 项通过
cargo fmt / clippy: 通过
```
