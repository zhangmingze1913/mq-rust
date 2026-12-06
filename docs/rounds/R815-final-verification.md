# R815 · 最终核验（328 项，三模式 + 远程一致性）

> 日期：2026-12-06
> 定位：对 1.0 现状做一次端到端核验，结果写入 [docs/36](../36-最终验收审计.md) 第 6 节。

---

## 1. 核验项与结果

| 项 | 结果 |
|---|---|
| `cargo test --workspace` | **328 passed / 0 failed** |
| `cargo fmt --check` | 通过 |
| `cargo clippy -D warnings` | 0 警告 |
| `scripts/check-docs.ps1 -SkipDist` | OK (tests=328) |
| `acceptance.sh quick`（R814） | `ACCEPTANCE_OK mode=quick`，gate 无重试 |
| `acceptance.sh full`（R811） | `ACCEPTANCE_OK mode=full`，328 + 100k 迁移 |
| `acceptance.sh docker`（R812） | `ACCEPTANCE_OK mode=docker`，3 节点 + 故障切换 |
| 远程一致性 | `remote main == local HEAD`，工作区 clean |

## 2. 覆盖矩阵（摘要）

- 4.9.8 Remoting：生产/消费/事务/延时/ACL/管理码（含 13/201/211/212/213/316/318/319/327）；
- 5.x gRPC：Messaging 17/17、Admin 16/16；
- 迁移：commitlog → mq-rust → 4.9.8 消费闭环，100k 基准；
- 容器：Docker 单机/k3s 单节点、3 节点 Raft、leader 故障、netns 分区。

## 3. 已知缺口（不在本轮范围）

| 项 | 结论 |
|---|---|
| 324/325/326 回复消息 | 不实现（R779 结论） |
| CQ/索引二进制迁移 | 不实现，重建代替（R747） |
| K8s 多节点 | 环境受限（R699） |
| lazy 默认化 | 非默认 |
| G21–G23 | 硬件依赖，不做承诺 |
| 物理掉电/真实分叉 | 未验证 |
| namesrv 318/319 | 落盘但仍仅回显（R810） |

## 4. 结论

在上述环境与已知缺口范围内，1.0 交付证据完整、可复验；后续轮次以回归与文档一致性为主。
