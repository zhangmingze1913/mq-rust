# R797 · `full` 回归：323 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：R791–R796 请求码改动后的完整模式复验
> 结果：`acceptance.sh full`（07:55:32Z–07:58:00Z）一次通过，`GATE_RETRY=0`、`TOTAL=323`、`migrate_100k=PASS`。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
GATE_RETRY=0
TOTAL=323
```

## 2. 覆盖的改动

| 轮次 | 改动 |
|---|---|
| R791 | 13 QUERY_BROKER_OFFSET |
| R792 | 201 订阅组覆盖测试 |
| R793 | 212 broker 侧按时间重置 |
| R794 | 316 清理空主题 |
| R795 | quick 回归（322） |
| R796 | 213 调整消费线程池代理 |

## 3. 结论

- 新增数值分支与代理逻辑未影响 SDK 4.x/5.x、lazy 索引、admin 冒烟；
- 迁移基准继续通过；
- gate 与 sdk 均无重试。

## 4. 下一步

- R798：终审归档到 323 项；或 docker 轮换与 327 评估。
