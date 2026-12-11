# R994 · 集群 p999 调优：刷盘间隔与写合并的影响

> 日期：2026-12-11
> 目标：定位并收敛集群 p999 尖峰（R993 观察到最高 1.9s）。
> 结果：**写合并（coalesce）在 4 线程下明显拖慢并放大 p999，保持默认关闭**；
> 性能模式推荐 **`MQ_RAFT_FSYNC_INTERVAL_MS=10` + 不合并**，300s 复核 p99 99.7ms、p999 242ms。

---

## 1. 短跑矩阵（180s，固定核 0-3/4-7，性能模式）

| 配置 | 消息数 | TPS 中位 | p99 max | p999 max |
|---|---|---|---|---|
| interval=5，coalesce=1 | 25,000 | 310 | 110ms | 287ms |
| interval=10，coalesce=1 | 35,000 | 390 | 212ms | **2.20s** |
| interval=20，coalesce=1 | 45,000 | 396 | 53ms | 381ms |
| interval=10，coalesce=0 | 60,000 | **467** | 79ms | 228ms |

`coalesce=1` 时批大小仅约 1.3，却为每条请求增加 300µs 窗口等待并放大尾部延迟；
`coalesce=0` 吞吐最高、p999 最低。

## 2. 300s 复核（coalesce=0）

| 配置 | 消息数 | TPS 中位 | p99 max | p999 max | leader_changes |
|---|---|---|---|---|---|
| interval=10 | 65,000 | **447** | 99.7ms | 242ms | 0 |
| interval=20 | 60,000 | 321 | 74.7ms | 404ms | 0 |

结论：**默认（coalesce=0）+ `MQ_RAFT_FSYNC_INTERVAL_MS=10`** 是当前 p999/吞吐最平衡的
集群性能配置；interval 增大反而降低吞吐（组提交批次更少）且 p999 更高。

## 3. 建议（写入运维配置）

- 集群性能模式：`MQ_RAFT_FSYNC_INTERVAL_MS=10`，**不要开启** `MQ_RAFT_COALESCE`；
- 默认持久化模式（interval=0）保持逐提交组提交，适用于强持久性优先场景；
- 每次变更仍以同批交替 A/B + `scripts/raft-cluster-longrun.sh` 复核。

## 4. 1.0 状态

不变：性能门槛（failed/p99/leader）已在性能模式达成，但 **多节点 kind / anti-affinity 未验证**，
版本保持 `v0.9.0-rc.1`。

## 5. 验证

```text
本轮仅脚本与文档（无 Rust 变更）：
cargo test --workspace → 361 passed（沿用 R993）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R994)
```
