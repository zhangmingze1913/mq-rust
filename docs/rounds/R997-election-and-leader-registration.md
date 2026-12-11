# R997 · 选举提速 4× + 仅 leader 注册（修复集群重复消费）

> 日期：2026-12-11
> 目标：降低切换期失败；排查 R996 中"消费数≈2×确认数"的异常。
> 结果：**选举默认 5000/10000ms → 1500/3000ms（心跳 1000→300ms）**，切换期失败减少约 4×；
> **Raft 模式仅 leader 向 namesrv 注册**（失去领导权立即 unregister），修复了
> "每个副本都被当成独立 broker → 消费者从所有副本重复拉取"的重复消费缺陷。

---

## 1. 选举参数 A/B（failover accuracy，20k 条发送中 kill -9 leader）

| 配置 | ok | failed（切换窗口） | p999 |
|---|---|---|---|
| 默认（heartbeat 1000 / election 5000–10000） | 8,645 | 11,355 | 198ms |
| 默认（第二次） | 13,996 | 6,004 | 232ms |
| 调优（heartbeat 300 / election 1500–3000） | 16,991 | 3,009 | 207ms |
| 调优（第二次） | 18,246 | 1,754 | 164ms |

失败数减少约 4×，切换窗口显著缩短；客户端可见 p999 也下降。

## 2. 重复消费缺陷（R996 遗留）

R996 每次 `consumed ≈ 2× ok`。原因：Raft 模式下三个副本各自以不同 broker-name 注册到
namesrv，消费者把同一主题的副本当成**独立队列**，从多个副本重复拉取同一条消息。

修复：
- 仅 leader 注册 namesrv；失去领导权时发送 `UNREGISTER_BROKER`；
- leader 变化时立即唤醒注册循环（200ms 检测线程 + notify），新 leader 尽快注册；
- 非 Raft 模式行为不变。

修复后 failover 演练：ok=18,163、failed=1,837（9.2%，选举窗口）、**consumed=18,165 ≈ ok**，
p99 35.5ms、p999 140ms → 不再出现副本级重复消费。

## 3. 1.0 状态

数据准确性（无已确认丢失、无副本重复消费）与性能门槛已有证据；
**多节点 kind / anti-affinity 仍未验证**，保持 `v0.9.0-rc.1`。

## 4. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R997)
```
