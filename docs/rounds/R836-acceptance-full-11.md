# R836 · `full` 回归：331 项 + 迁移基准一次通过

> 日期：2026-12-06
> 计划来源：R832–R835（回复消息链路与 mq-tc 去抖）后的完整模式复验
> 结果：`acceptance.sh full`（17:20:45Z–17:22:55Z）一次通过，`GATE_RETRY=0`、`TOTAL=331`、`migrate_100k=PASS`。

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
TOTAL=331
```

## 2. 结论

- 324/325→326 回复消息链路（含同步等待与落盘开关）在 full 模式下无回归；
- mq-tc 测试去抖后全工作区稳定；
- SDK 4.x/5.x、lazy 索引、admin 冒烟、100k 迁移全部通过。

## 3. 下一步

- R837：docker 轮换回归（3 节点 + 故障切换）；
- 或按 docs/40 进入 F2（CQ/索引迁移）设计评估。
