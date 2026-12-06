# R795 · 回归确认：quick 一次通过（322 项）

> 日期：2026-12-06
> 计划来源：R791/R792/R793/R794 四个请求码改动后的回归
> 结果：`acceptance.sh quick` 退出 0，`RETRY_COUNT=0`、`TOTAL=322`，`ACCEPTANCE_OK mode=quick`。

---

## 1. 本轮结果

```text
QUICK_EXIT=0
RETRY_COUNT=0        # gate
TOTAL=322
ACCEPTANCE_OK mode=quick
```

## 2. 覆盖的改动

| 轮次 | 改动 |
|---|---|
| R791 | 13 QUERY_BROKER_OFFSET |
| R792 | 201 订阅组覆盖测试 |
| R793 | 212 broker 侧按时间重置 |
| R794 | 316 清理空主题 |

SDK 4.x/5.x 冒烟、lazy 索引、admin 冒烟均通过，说明新增数值分支未影响既有协议路径。

## 3. 下一步

- R796：终审归档到 322 项；或继续 213/327 与 full/docker 轮换。
