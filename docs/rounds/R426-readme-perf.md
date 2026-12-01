# R426 · README 性能口径补齐三副本基线

> 日期：2026-12-01  
> 结果：README 性能摘要加入 600s/1200s 三副本与无 Raft 数据，避免只显示旧单条/批量数字。

---

## 1. 变更

```text
三副本 Raft 批量 256：600s 1.0–1.14M、1200s 1.43M
无 Raft 600s 4.92M
```

## 2. 质量门禁

```text
workspace: 132 项通过（文档改动）
docs consistency: OK
```
