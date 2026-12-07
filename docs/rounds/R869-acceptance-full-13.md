# R869 · `full` 轮换回归（回退后 333，无重试）

> 日期：2026-12-07
> 计划来源：R868 回退连接级流水线后确认无影响
> 结果：`acceptance.sh full`（00:51:26Z–00:55:11Z）一次通过，`GATE_RETRY=0`、`TOTAL=333`。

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

- 流水线实验的回退未影响任何验收阶段；
- 去抖后 gate 连续两次 full 无重试（R865/R869）；
- full/docker 交替节奏保持。

## 3. 下一步

- R870：docker 轮换，或进入观察/维护；
- 剩余已知限制（L1–L9）与性能结论均已有证据。
