# R873 · `full` 轮换回归（333，无重试）

> 日期：2026-12-07
> 计划来源：R871/R872 的刷盘实验（仅文档/测量脚本）后确认无影响
> 结果：`acceptance.sh full`（01:40:57Z–01:45:33Z）一次通过，`GATE_RETRY=0`、`TOTAL=333`。

---

## 1. 结果（退出码 0）

```text
ACCEPTANCE gate=PASS / gate_docs=SKIP
ACCEPTANCE sdk4=PASS / sdk5=PASS / sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS / migrate_100k=PASS
ACCEPTANCE_OK mode=full
GATE_RETRY=0
TOTAL=333
```

## 2. 结论

- 近三轮（R871/R872）仅新增测量与文档，产品代码未变；
- 去抖后 gate 连续三次 full 无重试（R865/R869/R873）；
- full/docker 交替节奏保持。

## 3. 下一步

- R874：docker 轮换，或进入观察/维护；
- 性能边界（flush 间隔、同步刷盘、group-commit）已完整刻画。
