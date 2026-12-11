# R993 · 集群 600s 长跑：性能门槛达成，1.0 仍差多节点验证

> 日期：2026-12-11
> 目标：按 docs/32 的固定 CPU 长跑门槛验证集群性能与 p999。
> 结果：新增 `scripts/raft-cluster-longrun.sh`；性能模式下连续 **3 次 ≥600s（实际各约 20 分钟）**
> 长跑：failed **0%**、p99 最大 **264ms**（≪10s 门槛）、leader_changes **0**、p999 407–1945ms。
> **1.0 仍不发布**：多节点 kind / anti-affinity 仍未验证。

---

## 1. 长跑脚本

`scripts/raft-cluster-longrun.sh`：
- 启动 namesrv + 3 个 Raft broker，broker 用 `taskset` 固定核（默认 0-3），Java 客户端固定 4-7；
- 反复执行同步批量发送（默认 5000 条/轮、4 线程），逐轮解析 `tps/p50/p99/p999/ok/failed`；
- 每轮采样 leader，统计 leader 切换；
- 结束时用 awk 汇总：消息数、failed%、TPS 中位/最小/最大、p99/p999 最大值、leader_changes；
- 性能模式环境变量：`MQ_RAFT_FSYNC_INTERVAL_MS=10`、`MQ_RAFT_COALESCE=1`。

## 2. 三次长跑结果（干净环境，固定核，性能模式）

| 轮次 | 消息数 | failed | failed% | TPS 中位 | p99 max | p999 max | leader_changes |
|---|---|---|---|---|---|---|---|
| 1 | 105,000 | 0 | 0.000% | 175 | 264ms | 1.945s | 0 |
| 2 | 60,000 | 0 | 0.000% | 330 | 102ms | 454ms | 0 |
| 3 | 70,000 | 0 | 0.000% | 273 | 117ms | 407ms | 0 |

对照 docs/32：failed ≤1%（达成，0%）、p99 ≤10s（达成，最大 264ms）、leader_changes
稳定（0）。**P1 性能门槛在本环境、性能模式下已满足。**

## 3. 1.0 判定（更新）

仍**不发布 1.0**，保持 `0.9.0-rc.1`。剩余阻塞项：

1. **多节点 kind / anti-affinity** 仍未验证（本会话环境无 kind/kubectl/helm，未安装）；
2. 默认持久化模式（逐提交组提交 fsync）集群 sync 仅 ~70 TPS，性能模式是有意的
   持久性权衡（断电最多丢 `interval` 毫秒），发布前需要明确默认策略与文档；
3. p999 仍有 407ms–1.9s 的尖峰（长跑中未导致失败），与 1.0 的稳定性承诺仍需观察。

## 4. 验证

```text
脚本变更（无 Rust 代码改动）：
cargo test --workspace → 361 passed（沿用 R992 状态）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R993)
```
