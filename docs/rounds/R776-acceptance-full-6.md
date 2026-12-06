# R776 · `full` 回归：315 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：[R775](../rounds/R775-acceptance-no-retry.md) 后的完整模式复验
> 结果：`acceptance.sh full`（04:11:14Z–04:13:32Z）一次通过，`RETRY_COUNT=0`、`TOTAL=315`，含 100k 迁移基准。

---

## 1. 本轮结果（退出码 0）

```text
RETRY_COUNT=0
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
TOTAL=315
```

## 2. 结论

- R773/R774 的启动加固在 `full` 模式下同样保持稳定（无重试）；
- 迁移基准（`bench-migrate 100000`）继续通过；
- 与 R775 的 quick 结果一致，gate 均为首次通过。

## 3. 下一步

- R777：`docker` 模式轮换回归（3 节点 + 故障切换）；或继续管理码边界。
