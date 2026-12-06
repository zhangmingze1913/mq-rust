# R811 · `full` 回归：328 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：R807–R810（namesrv 318/319 与持久化）后的完整模式复验
> 结果：`acceptance.sh full`（10:17:40Z–10:19:49Z）一次通过，`GATE_RETRY=0`、`TOTAL=328`、`migrate_100k=PASS`。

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
TOTAL=328
```

## 2. 结论

- namesrv 配置读写与 `namesrv-overrides.json` 恢复在 full 模式下稳定；
- SDK 4.x/5.x、lazy 索引、admin 冒烟、100k 迁移全部通过；
- gate 与 sdk 均无重试。

## 3. 下一步

- R812：终审归档到 328 项；或收尾观察。
