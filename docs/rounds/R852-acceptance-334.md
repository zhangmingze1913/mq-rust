# R852 · `full` 回归（334）+ 两处 clippy 修正

> 日期：2026-12-06
> 计划来源：R851 的 F2 直读改动
> 结果：`full` 一次通过（334 项 + 100k 迁移）；验收暴露的两条 clippy lint 已修正。

---

## 1. 本轮结果（20:58:02Z–21:00:10Z）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
GATE_RETRY=0
TOTAL=334
```

迁移基准关键行：
```text
append messages=100000 ms=902 rate=110806/s
import ms=2385 rate=41928/s
cold start (replay) open_only ms=1643 messages=100000
cold start (lazy)   open_only ms=5    messages=100000
```

## 2. 修正的 lint（验收 gate 暴露）

| lint | 修复 |
|---|---|
| `clippy::needless_borrow` | `Self::commitlog_dir(&root, …)` → `Self::commitlog_dir(root, …)` |
| `clippy::manual_chunks_exact` | `data.chunks_exact(20)` → `data.as_chunks::<20>().0` |

两次失败都是 gate 阶段 clippy 报错（`-D warnings`），其余阶段已通过；修正后一次全绿。

## 3. 结论

- F2 的直读路径（`commitlog/` 目录映射、预分配段长度、读取边界）不影响既有 `migrate-4x` 与常规启动；
- lazy 冷启动 5ms vs replay 1643ms 的对比保持不变。

## 4. 下一步

- R853：可选 `index/` 复用；或回到性能/文档维护；
- 剩余已知限制：K8s 多节点（环境）、异步锁竞争（暂缓）、p999 裸机复测。
