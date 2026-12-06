# R801 · 回归确认：quick 一次通过（325 项）

> 日期：2026-12-06
> 计划来源：R799/R800（perm 与持久化）后的回归
> 结果：`acceptance.sh quick` 退出 0，`RETRY_COUNT=0`、`TOTAL=325`，`ACCEPTANCE_OK mode=quick`。

---

## 1. 本轮结果

```text
QUICK_EXIT=0
RETRY_COUNT=0        # gate
TOTAL=325
ACCEPTANCE_OK mode=quick
```

## 2. 覆盖的改动

| 轮次 | 改动 |
|---|---|
| R799 | per-topic perm（4/6）、只读拒绝、327 |
| R800 | perm 写穿 `topic_perms.json` + 启动恢复；suggest 去抖 |

SDK 4.x/5.x、lazy 索引、admin 冒烟全部通过，说明写入路径上的 perm 校验与启动恢复未影响既有流程。

## 3. 下一步

- R802：终审归档到 325 项；或 full/docker 轮换。
