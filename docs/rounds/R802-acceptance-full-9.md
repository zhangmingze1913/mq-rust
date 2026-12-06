# R802 · `full` 回归：325 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：R799–R801（主题权限与持久化）后的完整模式复验
> 结果：`acceptance.sh full`（09:02:10Z–09:04:18Z）一次通过，`GATE_RETRY=0`、`TOTAL=325`、`migrate_100k=PASS`。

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
TOTAL=325
```

## 2. 结论

- perm 校验（写入路径）与 `topic_perms.json` 恢复在 full 模式下稳定；
- SDK 4.x/5.x、lazy 索引、admin 冒烟、100k 迁移全部通过；
- gate 与 sdk 均无重试。

## 3. 下一步

- R803：终审归档到 325 项；或 docker 轮换。
