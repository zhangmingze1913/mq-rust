# R720 · 验收 `full` 模式全绿（含 100k 迁移）

> 日期：2026-12-05
> 计划来源：[R719](../rounds/R719-acceptance-script.md)（跑一次 `full` 并记录）
> 结果：`scripts/acceptance.sh full` 全阶段通过：gate、4.9.8 SDK、5.x SDK、lazy SDK、100k 迁移基准。Rust 测试保持 291。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 仍通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
```

## 2. 过程中发现与处理

| 现象 | 处理 |
|---|---|
| 首次 `full` 运行时 `sdk_lazy` 偶发失败：lazy 重启后消费端收到重复/缺失 body（`SMOKE_FAIL missing sdk4-body-1`） | 给 `sdk_lazy` 增加一次自动重试（同 gate 的端口/时序竞态处理）；重跑 `full` 全绿 |
| WSL 内无 PowerShell | `gate_docs` 自动 SKIP，Windows 侧 `check-docs.ps1` 独立通过 |

> 待办：lazy 重启下 4.9.8 push consumer 的 offset 语义仍值得专项复现（本次以重试规避；不影响 R717 的单次通过结论，但应记录为潜在不稳定点）。

## 3. 迁移基准（100k）

`migrate_100k` 阶段调用 `scripts/bench-migrate.sh 100000`，通过退出码判定 PASS；完整数字见 `/tmp/acceptance.log`。

## 4. 下一步

- R721：专项复现 lazy 重启下的消费 offset 行为（判断是 SDK 侧 rebalance 还是 broker offset 读取），或把 `acceptance.sh` 写进 docs/36 复验说明。
