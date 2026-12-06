# R756 · 回归确认：acceptance full 全绿（307 项）

> 日期：2026-12-06
> 计划来源：[R755](../rounds/R755-acl-runtime.md)（ACL 运行时变更后的回归）
> 结果：`scripts/acceptance.sh full` 全绿：gate（307 项）、4.9.8/5.x/lazy SDK、admin_smoke、100k 迁移基准。日志校验：`TOTAL_PASSED=307`、各 SDK/ADMIN 标记齐全。

---

## 1. 本轮结果（退出码 0，08:25:48Z–08:28:05Z）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
```

## 2. 日志校验

```text
TOTAL_PASSED=307
SDK4_SMOKE_OK / SDK_SMOKE_OK / LAZY_SDK_SMOKE_OK
ADMIN_SMOKE_OK configKeys=5 runtimeKeys=17
```

## 3. 说明

首次尝试时宿主上的辅助包装脚本被清理，读到的是旧日志；已重建包装脚本并重新运行，以上为**新鲜运行**（日志时间与 START/END 一致）。

## 4. 结论

R755（ACL 50/51 运行时增删）与 mq-raft 选举等待放宽未引入回归；307 项 + 迁移基准全绿。

## 5. 下一步

- R757：终审归档到 307 项；或继续管理码保真/边界测试。
