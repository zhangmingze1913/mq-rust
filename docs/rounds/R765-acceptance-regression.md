# R765 · 回归确认：acceptance quick 全绿（311 项）

> 日期：2026-12-06
> 计划来源：[R761–R764](../rounds/R764-delay-offset.md) 的回归
> 结果：`scripts/acceptance.sh quick` 全绿；日志校验 `TOTAL_PASSED=311`，ADMIN_SMOKE 的 runtime 字段数从 17 增至 **18**（R762 新增 `commitLogDirCapacity`）。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE_OK mode=quick
```

## 2. 日志校验

```text
TOTAL_PASSED=311
SDK4_SMOKE_OK / SDK_SMOKE_OK / LAZY_SDK_SMOKE_OK
ADMIN_SMOKE_OK configKeys=5 runtimeKeys=18
```

## 3. 结论

- R761（PULL commitOffset）、R762（commitLogDirCapacity）、R763（303 覆盖）、R764（45 延迟位点）未引入回归；
- `admin_smoke` 的 runtime 字段数变化正是 R762 的可见效果。

## 4. 下一步

- R766：终审归档到 311 项；或做 `docker` 模式轮换回归。
