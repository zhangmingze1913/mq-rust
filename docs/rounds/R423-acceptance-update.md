# R423 · 最终验收报告补 R208–R422 增量

> 日期：2026-12-01  
> 结果：在最终验收报告头部补充最近 200+ 轮的测试、性能、Controller、DLedger 边界，避免报告停留在 R207。

---

## 1. 新增摘要

```text
测试 131 项
Controller TTL 45s，切换约 45–50s
三副本 600s 1.0–1.14M，1200s 1.43M
无 Raft 600s 4.92M / p99 1s
DLedger 原生 RPC 未实现（HTTP 语义等价）
```

## 2. 目的

- 让最终验收报告与 README/15/20 一致；
- 明确剩余差距（5 万硬件、p99 长尾、内存 1.45GB、DLedger 原生）；
- 不改变 RC 验收结论。

## 3. 质量门禁

```text
workspace: 131 项通过（文档改动）
docs consistency: OK
```
