# R814 · 回顾性回归：quick 一次通过（328 项）

> 日期：2026-12-06
> 计划来源：R810–R812 后的收尾回归
> 结果：`acceptance.sh quick` 退出 0，`RETRY_COUNT=0`、`TOTAL=328`，`ACCEPTANCE_OK mode=quick`。

---

## 1. 本轮结果

```text
QUICK_EXIT=0
RETRY_COUNT=0        # gate
TOTAL=328
ACCEPTANCE_OK mode=quick
```

## 2. 覆盖

- SDK 4.x/5.x 冒烟、lazy 索引、admin 冒烟全部通过；
- namesrv 318/319 与 `namesrv-overrides.json` 恢复、211 代理、per-topic perm 均未引入回归。

## 3. 下一步

- R815：收尾归档或最终审计。
