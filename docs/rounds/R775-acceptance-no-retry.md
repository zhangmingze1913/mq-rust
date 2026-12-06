# R775 · 稳定性确认：quick 一次通过（315 项，无重试）

> 日期：2026-12-06
> 计划来源：[R774](../rounds/R774-startup-probe.md)（探测式启动是否消除偶发）
> 结果：`acceptance.sh quick` 首次 gate 即通过（`RETRY_COUNT=0`），`TOTAL=315`，无 FAILED 行——R773/R774 的启动加固生效。

---

## 1. 本轮结果（退出码 0）

```text
RETRY_COUNT=0
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE_OK mode=quick
TOTAL=315
```

## 2. 对比

| 轮次 | 现象 |
|---|---|
| R773 quick | gate 失败 1 次后重试通过（`RETRY cargo test` 出现 1 次，日志含 `admin_commands_require_an_admin_account ... FAILED`） |
| R775 quick | 首次通过，无重试、无 FAILED |

## 3. 结论

- acl_admin 的探测式启动 + 12 个辅助的存活窗口，消除了当前可复现的端口竞态；
- 该加固只影响测试装置，不改变 broker 行为；
- 仍建议在 CI 中保留 gate 单次重试作为兜底。

## 4. 下一步

- R776：做一次 `full` 或 `docker` 回归；或继续管理码边界。
