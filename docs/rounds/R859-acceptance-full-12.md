# R859 · `full` 轮换回归（333 项 + 100k 迁移）

> 日期：2026-12-06
> 计划来源：R858 docker 全绿后的 full 轮换
> 结果：`acceptance.sh full`（22:45:49Z–22:49:44Z）一次通过，`GATE_RETRY=0`、`TOTAL=333`。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
GATE_RETRY=0
TOTAL=333
```

## 2. 结论

- 333 项测试 + 100k 迁移基准一次通过，无重试；
- 与 R858 的 docker 全绿组成"full/docker 交替"验收节奏：full 覆盖迁移/直读，docker 覆盖集群/故障切换；
- F2 直读路径（R850/R851）与 test-count 校正（R855）在两种模式下均稳定。

## 3. 下一步

- R860：维护性轮次（文档巡检/链接检查），或按需再做性能复测；
- 已知限制与性能结论已归档（docs/40 L1–L9、docs/39 §19）。
