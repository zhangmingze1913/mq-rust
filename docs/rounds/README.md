# 轮次记录索引（R01–R1001）

> 本目录保存逐轮记录，共 **969** 篇。命名：`R<编号>-<短名>.md`；
> 每篇包含目标、改动、验证命令与结果（含负结果）。
> 当前结论以权威文档为准：[docs/20](../20-交付索引.md)、[docs/32](../32-1.0-checklist.md)、
> [docs/36](../36-最终验收审计.md)。旧版文档地图见 [docs/49](../49-历史轮次索引.md)。

## 1. 按编号区间

| 区间 | 篇数 | 起点 | 终点 |
|---|---|---|---|
| R1–R100 | 90 | [R01.md](R01.md) | [R100-sdk-edge-modes.md](R100-sdk-edge-modes.md) |
| R101–R200 | 98 | [R101-startdeliver-restart.md](R101-startdeliver-restart.md) | [R200-github-sync-batch64.md](R200-github-sync-batch64.md) |
| R201–R300 | 99 | [R201-batch-apply.md](R201-batch-apply.md) | [R300-index-query-pagination.md](R300-index-query-pagination.md) |
| R301–R400 | 96 | [R301-secondary-log-dirs.md](R301-secondary-log-dirs.md) | [R400-snapshot-period.md](R400-snapshot-period.md) |
| R401–R500 | 100 | [R401-600s-repeat.md](R401-600s-repeat.md) | [R500-raft3-peers.md](R500-raft3-peers.md) |
| R501–R600 | 100 | [R501-raft-file-lock.md](R501-raft-file-lock.md) | [R600-grpc-admin.md](R600-grpc-admin.md) |
| R601–R700 | 96 | [R601-grpc-admin-accumulation.md](R601-grpc-admin-accumulation.md) | [R699-docker-failover.md](R699-docker-failover.md) |
| R701–R800 | 90 | [R701-minute-window-stats.md](R701-minute-window-stats.md) | [R800-perm-persist.md](R800-perm-persist.md) |
| R801–R900 | 100 | [R801-acceptance-325.md](R801-acceptance-325.md) | [R900-lazy-scan-each.md](R900-lazy-scan-each.md) |
| R901–R1000 | 99 | [R901-optimization-summary.md](R901-optimization-summary.md) | [R1000-kind-antiaffinity.md](R1000-kind-antiaffinity.md) |
| R1001–R1100 | 1 | [R1001-kind-pvc-catchup.md](R1001-kind-pvc-catchup.md) | [R1001-kind-pvc-catchup.md](R1001-kind-pvc-catchup.md) |

> 单个轮次文件可直接在目录中按编号检索；`docs/49` 保留了旧版 README 的逐轮大表。

## 2. 1.0 发布相关轮次（R991–R1001）

| 轮次 | 主题 |
|---|---|
| [R991-cluster-drills](R991-cluster-drills.md) | 集群演练修复与集群性能基线 |
| [R992-cluster-write-path](R992-cluster-write-path.md) | 写合并/异步刷盘/1.0 判定 |
| [R993-cluster-longrun](R993-cluster-longrun.md) | 3×600s 长跑 |
| [R994-p999-tuning](R994-p999-tuning.md) | p999 调优（合并关闭、interval=10） |
| [R995-raft-conn-pool](R995-raft-conn-pool.md) | Raft RPC 连接池 |
| [R996-failover-accuracy](R996-failover-accuracy.md) | leader 被杀时的业务准确性 |
| [R997-election-and-leader-registration](R997-election-and-leader-registration.md) | 选举提速 + 仅 leader 注册 |
| [R998-startup-registration-and-biz](R998-startup-registration-and-biz.md) | 启动注册竞态 + 延迟/事务 |
| [R999-longrun3-and-catchup](R999-longrun3-and-catchup.md) | 新默认 3×600s + follower 追平 |
| [R1000-kind-antiaffinity](R1000-kind-antiaffinity.md) | kind 三节点 anti-affinity |
| [R1001-kind-pvc-catchup](R1001-kind-pvc-catchup.md) | kind PVC + 杀 broker 追平 |

## 3. 约定

1. 每轮一个文件，编号连续；同一轮的分支记录用短名区分；
2. 负结果保留并标注，避免重复尝试（清单见 [docs/20](../20-交付索引.md) §7）；
3. 轮次记录是过程证据；与最终结论冲突时以 [docs/32](../32-1.0-checklist.md) 与
   [docs/36](../36-最终验收审计.md) 为准；
4. 新增轮次后更新本文件与 `docs/20`、`docs/README`。
