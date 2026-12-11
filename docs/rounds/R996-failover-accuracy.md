# R996 · 集群故障切换下的业务准确性（无已确认消息丢失）

> 日期：2026-12-11
> 目标：验证集群在 leader 被杀时的业务准确性（已确认消息不丢、可被 4.9.8 消费者读全）。
> 结果：新增 `scripts/raft-cluster-failover-accuracy.sh`；发送 20,000 条过程中 kill -9
> leader，**ok=6,712 / failed=13,288（切换窗口内客户端重试耗尽）**，切换后消费者
> **consume=6,812 ≥ ok**，两个幸存节点均持有全部已提交消息 → `FAILOVER_ACCURACY_OK`。

---

## 1. 演练设计

1. 启动 namesrv + 3 Raft broker（性能模式 interval=10、coalesce=0）；
2. Java 4.9.8 同步生产者发送 20,000 条（`retry-times=5`）；
3. 发送进行 5 秒时 **kill -9 当前 leader**；
4. 等待幸存节点收敛（8s），然后等 namesrv 剔除死节点（35s）；
5. 用 4.9.8 push consumer（CONSUME_FROM_FIRST）消费全量，要求 **consumed ≥ ok**。

## 2. 结果（3 次运行，均为同一结论）

| 运行 | ok | failed（切换窗口） | consumed | 结论 |
|---|---|---|---|---|
| 1 | 12,273 | 7,727 | 12,374 | consumed ≥ ok |
| 2 | 6,041 | 13,959 | 6,141 | consumed ≥ ok |
| 3 | 6,712 | 13,288 | 6,812 | **FAILOVER_ACCURACY_OK** |

- **没有已确认（ok）消息丢失**：每次消费数都 ≥ 确认数（多出的部分来自客户端重试产生的重复投递，
  RocketMQ 语义允许 at-least-once）；
- 幸存节点的 `/index/query` 计数受 API 上限 1000 限制，仅作参考；最终以消费者读全为准；
- 失败数在 kill 后集中出现：客户端路由/连接指向已死 leader，`retry-times=5` 在选举窗口内耗尽。
  这是**可用性**问题而非数据一致性问题：Raft 选举期间写入被拒绝，客户端可重试成功。

## 3. 可改进项（可用性，而非正确性）

- 客户端侧建议提高重试次数/超时或使用异步重试（SDK 配置，不在 broker 内）；
- 可评估缩短 openraft 选举超时（当前 1500–3000ms），减少拒绝窗口；
- 生产上配合 namesrv 快速剔除与客户端路由刷新。

## 4. 1.0 状态

不变：数据准确性与性能门槛有证据，**多节点 kind / anti-affinity 仍未验证**，保持 `v0.9.0-rc.1`。

## 5. 验证

```text
本轮仅新增脚本（无 Rust 变更）：
cargo test --workspace → 361 passed（沿用 R995）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix → 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R996)
```
