# R998 · 启动注册竞态修复 + 集群延迟/事务准确性

> 日期：2026-12-11
> 目标：确认新选举默认下的稳定性；补齐集群内延迟/事务业务准确性。
> 结果：修复 Raft 启动阶段副本短暂注册导致的重复消费（业务演练 3→1 次投递）；
> 新增长跑复核（85k 条、0 失败、TPS 中位 **503**、p99 60.8ms、p999 **300ms**、
> leader_changes 0）；新增集群延迟/事务演练（CLUSTER_BIZ_OK）。

---

## 1. 启动注册竞态（重复投递根因之二）

R997 已改为仅 leader 注册，但 `raft_enabled` 在 **Raft 实例创建后**才置位；注册循环
在此之前已经以普通 broker 身份注册了三个副本，导致 namesrv 路由短时间包含全部副本，
消费者会从多个副本重复拉取（业务演练中 txn 消费 3 次）。

修复：`raft_enabled` 在启动时由 `--raft-listen/--raft-peers` 参数直接初始化，
注册循环从第一轮就进入 leader-only 模式；followers 立即 unregister。
修复后同一业务演练 **delayed/txn 各只投递 1 次**（此前 3 次）。

## 2. 新选举默认下的 300s 长跑（性能模式）

| 指标 | 结果 |
|---|---|
| 消息数 | 85,000 |
| failed | **0（0.000%）** |
| TPS 中位 / 最小 / 最大 | **503** / 188 / 738 |
| p99 max | **60.8ms** |
| p999 max | **300ms** |
| leader_changes | **0** |

较 R993（TPS 中位 175–330、p999 最高 1.9s）明显改善：选举提速与仅 leader 注册
同时减少了切换抖动与副本重复负载。

## 3. 集群业务准确性（新增）

- `tools/sdk-smoke-4x/.../ClusterBizSmoke.java` + `scripts/raft-cluster-business.sh`：
  在 3 节点 Raft 集群上验证 **延迟消息**（level 1，实测 1,163ms 后投递）与
  **事务消息**（COMMIT 投递、ROLLBACK 不投递）；
- 结果：`CLUSTER_BIZ_OK delay_ms=1163 txn_received=1 delay_received=1`，
  三节点存储一致，`CLUSTER_BIZ_ACCURACY_OK`。

注：`/index/query` 在不带 key 时忽略 topic 且返回数上限 1000，仅作参考；
准确性以消费者实际投递为准。

## 4. 1.0 状态

数据准确性（无丢失、无副本重复消费）、业务覆盖（延迟/事务/故障切换）与性能门槛
（failed 0%、p99 60.8ms、p999 300ms、leader 稳定）均有本环境证据；
**多节点 kind / anti-affinity 仍未验证**，保持 `v0.9.0-rc.1`。

## 5. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R998)
```
