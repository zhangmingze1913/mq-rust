# R727 · 验收 quick 纳入 admin_smoke 后全绿

> 日期：2026-12-06
> 计划来源：[R726](../rounds/R726-admin-smoke.md)（admin smoke 接入 acceptance.sh）
> 结果：`scripts/acceptance.sh quick` 现在包含 `admin_smoke` 阶段，全部通过；Rust 测试保持 293。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS      # 官方 4.9.8 MQAdmin：26/28/25
ACCEPTANCE_OK mode=quick
```

## 2. 说明

- `admin_smoke` 由 R726 的 `scripts/admin-smoke-4x.sh` 驱动，使用官方 `rocketmq-tools:4.9.8`；
- quick 模式现在覆盖：静态门禁、4.9.8 SDK、5.x SDK、lazy SDK、4.9.8 管理命令；
- `full`/`docker` 模式在此之上再加 100k 迁移与 Docker 3 节点集群（R720/R723 已验证）。

## 3. 下一步

- R728：最终归档（docs/36 覆盖 R571–R727、发行说明与验收矩阵收尾），或继续边界测试。
