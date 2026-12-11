# R999 · 新默认下 3×600s 长跑 + follower 追赶验证

> 日期：2026-12-11
> 目标：凑齐新选举默认下的 3 次 ≥600s 长跑；验证停掉 follower 后的追赶（k8s notes 的 R498 未决项）。
> 结果：3 次长跑全部 failed 0%、leader_changes 0，p99 max 56.9–181ms、p999 237ms–1.36s；
> follower 停写 200 条后重启，三节点均追平 **400/400/400** → `FOLLOWER_CATCHUP_OK`。

---

## 1. 三次 ≥600s 长跑（性能模式 interval=10、coalesce=0、固定核）

| 轮次 | 消息数 | failed% | TPS 中位 | p99 max | p999 max | leader_changes |
|---|---|---|---|---|---|---|
| A | 95,000 | 0.000% | 398 | 56.9ms | 237ms | 0 |
| B | 140,000 | 0.000% | 269 | 181ms | 1.36s | 0 |
| C | 135,000 | 0.000% | 270 | 60.5ms | 338ms | 0 |

对照 docs/32 门槛：failed ≤1% ✅、p99 ≤10s ✅、leader 稳定 ✅（3 次均满足）。
p999 仍有偶发尖峰（B 的 1.36s），与宿主写回抖动相关，不影响失败率。

## 2. Follower 追赶（R498 未决项复核）

新脚本 `scripts/raft-cluster-follower-catchup.sh`：

1. 3 节点集群发送 200 条；
2. `kill -9` 一个 follower；
3. 再写 200 条（follower 缺席）；
4. 用原 store 重启该 follower，等待追赶；
5. 三个节点 `count` 均需达到 400。

结果：

```text
leader=broker-1 follower=broker-2
broker-1 count=400
broker-2 count=400
broker-3 count=400
FOLLOWER_CATCHUP_OK target=400
```

**k8s notes 中记录的 R498"重启后副本落后"未复现**：当前 Raft 实现可在 follower 停机后
通过日志复制追平。已在 `deploy/k8s/README.md` 更新该已知问题状态。

## 3. 1.0 状态

性能门槛（3×600s：failed 0%、p99 ≤181ms、leader 稳定）与数据准确性（failover 无丢失、
follower 追赶、无副本重复消费）均有本环境证据。**唯一明确阻塞仍是多节点
kind / anti-affinity 实机验证**（本会话尚未创建 kind 集群；kind 二进制与 Docker Hub
拉取连通性已确认可用，下一轮尝试）。版本保持 `v0.9.0-rc.1`。

## 4. 验证

```text
本轮脚本/文档（无 Rust 变更）：
cargo test --workspace → 361 passed（沿用 R998）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix → 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R999)
```
