# R730 · 回归确认：acceptance quick 全绿（295 项）

> 日期：2026-12-06
> 计划来源：[R729](../rounds/R729-reset-220.md)（新改动后的回归确认）
> 结果：`scripts/acceptance.sh quick` 全绿，覆盖 295 项 Rust 测试、4.9.8/5.x/lazy SDK 与官方 4.9.8 MQAdmin。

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

## 2. 覆盖范围

| 阶段 | 内容 |
|---|---|
| gate | fmt + clippy + `cargo test --workspace`（295 项） |
| sdk4 | 官方 4.9.8 生产+消费 |
| sdk5 | 官方 5.x Simple/Push/PushRetry/PushDlq |
| sdk_lazy | lazy 重启后官方 4.9.8 SDK 再次生产/消费 |
| admin_smoke | 官方 4.9.8 MQAdmin 26/28/25 |

`full` 模式额外含 100k 迁移（R720/R722 已绿），`docker` 模式额外含 Docker 3 节点集群与故障切换（R723 已绿）。

## 3. 结论

R728（ACL 管理码）与 R729（220 重置位点）未引入回归；管理面扩展与 SDK/lazy 路径均保持通过。

## 4. 下一步

- R731：终审归档到 295 项（docs/36 已更新，确认发行说明数字），或继续边界测试。
