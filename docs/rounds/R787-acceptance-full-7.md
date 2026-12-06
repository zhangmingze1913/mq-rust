# R787 · `full` 回归：318 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：[R785/R786](../rounds/R786-stability.md) 后的完整模式复验
> 结果：`acceptance.sh full`（06:33:37Z–06:35:59Z）一次通过，`GATE_RETRY=0`、`TOTAL=318`、`migrate_100k=PASS`。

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
TOTAL=318
```

## 2. 结论

- R785 的 220 时间戳与测试竞态根因修复在 full 模式下稳定（gate 无重试）；
- `sdk_lazy` 在 full 中一次通过（R786 的 3 次重试未触发）；
- 迁移基准（100k）继续通过。

## 3. 下一步

- R788：终审归档到 318 项；或 `docker` 模式轮换回归。
