# R722 · 验收 `full` 二次全绿（sdk_lazy 无需重试）

> 日期：2026-12-05
> 计划来源：[R721](../rounds/R721-lazy-offset-stability.md)（确认修复后 lazy 阶段稳定）
> 结果：`scripts/acceptance.sh full` 再次全绿，**未触发** sdk_lazy 重试。测试 292。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS         # 日志中无 RETRY 行
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE_OK mode=full
```

## 2. 结论

- R721 的修复（lazy 第二阶段独立消费组）使 sdk_lazy 从"偶发失败、依赖重试"变为**一次通过**；
- 292 项 Rust 测试 + 4.9.8/5.x/lazy 三个 SDK 阶段 + 100k 迁移均在同一命令下可复验；
- `gate_docs` 在 WSL 内自动 SKIP，由 Windows 侧 `check-docs.ps1`（tests=292, round=R722）独立把关。

## 3. 下一步

- R723：可选跑一次 `acceptance.sh docker`（Docker 3 节点 + 故障切换）纳入同一命令，或继续边界测试/收尾。
