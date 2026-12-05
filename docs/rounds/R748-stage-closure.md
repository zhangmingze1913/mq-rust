# R748 · 阶段收口：303 项证据与剩余项

> 日期：2026-12-06
> 定位：R571–R747 的阶段收口。基线 **303 项 Rust 测试**，`acceptance.sh` quick/full/docker 历史全绿，真实 4.9.8 store 闭环含位点断言。

---

## 1. 证据矩阵

| 项 | 结果 | 轮次 |
|---|---|---|
| `cargo test --workspace` | **303 passed / 0 failed** | R745/R746 |
| fmt / clippy | 通过 / 0 警告 | 每轮 |
| 4.9.8 SDK | `SDK4_SMOKE_OK` | R631/R720 |
| 5.x SDK（4 客户端） | `SDK_SMOKE_OK` / `PUSH_*` | R635/R720 |
| lazy 启动 + 4.9.8 SDK | `LAZY_SDK_SMOKE_OK`（含索引断言 6 条） | R717/R739 |
| 官方 4.9.8 MQAdmin | 26/28/25 实机通过 | R726 |
| 真实 4.9.8 store 闭环 | `IMPORT_CLOSED_LOOP_OK` + `MIGRATE_OFFSETS_OK` | R743 |
| 一键验收 | `ACCEPTANCE_OK mode=quick/full/docker` | R719/R723/R742 |
| Docker 3 节点 + 故障切换 | `DOCKER_RAFT_CLUSTER_OK` / `FAILOVER_OK` | R698/R723 |
| 1M 迁移基准 | 51.9s（19.3k/s） | R697 |
| lazy 1M 启动 | 22ms | R678–R680 |

## 2. 本轮校正

- `docs/37` 的测试数字由 297 更新为 **303**，范围 R571–R747；迁移闭环行补 `MIGRATE_OFFSETS_OK`；
- `docs/36` 范围/轮次对齐 R747。

## 3. 剩余项（已归档结论）

| 项 | 结论 |
|---|---|
| K8s 多节点 | 环境受限（registry/单主机），Docker 3 节点替代验证（R699 结论） |
| CQ/索引二进制迁移 | 不可行，重建代替（R747 结论） |
| lazy 默认化 | 非默认、快照仍慢；lazy 功能面已含 SDK/索引（R717/R738/R739） |
| G21/G22/G23 | Reput 异步化、固定 SLO、5 万 TPS：硬件/调度依赖，不做承诺 |
| 真实掉电/分叉 | 逻辑与单机演练覆盖，物理掉电未验证 |

## 4. 状态

- 工作区 clean，远端 `main` 与本地一致；
- 所有可在此环境验证的 4.9.8/5.x/容器/迁移/SDK 证据都记录在 docs/36 与本轮矩阵；
- 后续轮次继续做增量（管理码保真、边界测试、文档一致性），不再重复"1.0 已完成"的表述。
