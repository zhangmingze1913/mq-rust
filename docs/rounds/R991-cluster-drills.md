# R991 · 集群用例：分区演练修复与集群性能/p999 基线

> 日期：2026-12-11
> 目标：重点测试集群用例（性能、业务准确性、p999），系统性优化。
> 结果：5 个 Raft 集群演练全部通过（修复了分区演练的单机隔离缺陷）；
> 新增集群性能脚本；定位 **Raft 日志逐条 fsync** 是集群吞吐主瓶颈，落地两项优化
> （applied 标记按批落盘、fsync 组提交），持久化开启下 async 399 → **672 TPS**。

---

## 1. 集群演练（scripts/raft-*）

| 演练 | 结果 |
|---|---|
| `raft-cluster-smoke` | PASS（3 节点复制，全部节点可查） |
| `raft-failover-smoke` | PASS（leader=1 → new=2） |
| `raft-freeze-smoke` | PASS（leader=1 → new=2） |
| `raft-partition-smoke` | **修复后 PASS**（leader=1 → new=3，恢复后旧 leader 追平） |
| `raft-netns-partition-smoke` | PASS（leader=1 → new=3） |

### 1.1 分区演练的两个缺陷（已修复）

1. **清理规则错误**：`heal_all` 用 `iptables -D <原 -I 参数>` 删除，语法非法且被
   `2>/dev/null` 吞掉，DROP 规则永久残留，污染后续所有集群测试；
   现改为记录 `chain|spec` 并用 `iptables -D chain spec` 删除；
2. **单机隔离错误**：原实现按 peer 端口全局 DROP，同一台主机上把**幸存者之间的通信
   也切断**，导致 `PARTITION_NO_LEADER`（2、3 无法组成多数派）。
   现每个 broker 以独立 uid（`setpriv`）运行，分区时只 DROP 被隔离节点的 raft 入端口
   与其 uid 的全部出站流量，幸存者 2↔3 不受影响。

## 2. 集群性能基线（3 brokers + Raft + namesrv）

新增 `scripts/raft-cluster-perf.sh`：Java 同步发送（p50/p99/p999）、Rust loadgen
异步 TPS、三节点复制准确性检查，并输出 leader `/raft/state` 指标。

| 场景 | 结果 |
|---|---|
| Java 同步 4 线程 20k | 68–85 TPS，p50 40–53ms、p99 148–216ms、**p999 261–998ms** |
| loadgen 32 连接 50k | 399 TPS（优化前）→ **672 TPS**（优化后） |
| 复制准确性 | 3 节点均可查到消息（PASS） |

诊断（leader `/raft/state`）：`rpc_exchange_us` 在 fsync 开启时累计 127–180s，
关闭 fsync 仅 19s；异步 TPS 也从 399 升到 **3,349**（`MQ_RAFT_FSYNC=0` 仅为诊断，
非默认）。说明每条 Raft entry 的日志 fsync 被串行等待，是集群吞吐与 p999 的主因。

## 3. 本轮优化

1. **applied 标记按批落盘**：`MessageSM::apply` 原本每条 entry 都写 `applied.json`
   （create+rename），改为每批 apply 结束写一次；
2. **Raft 日志 fsync 组提交**：`DiskLogStore::write_records` 写入页缓存后取序号，
   由其中一个 writer 对整批执行一次 `sync_data`，其余 writer 观察到序号已覆盖即跳过
   （`fsync_lock + written_seq/synced_seq`），默认持久化语义不变。

效果：持久化开启下 async **399 → 672 TPS**；关闭 fsync 时 3,349 TPS 说明剩余空间在
「每条客户端写入一个 Raft entry」的串行提交，而非磁盘本身。

## 4. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R991)
```

## 5. 下一轮（R992）

1. **服务端 Raft 写入合并**：把并发 SEND 聚合为 `RaftCommand::Batch`（例如 200–500µs
   窗口、最多 N 条），一次 fsync 覆盖一批，目标集群 async ≥ 3k TPS；
2. Raft RPC 连接复用（当前每 RPC 新建 TCP，`rpc_connect_us` 约 0.3ms/次）；
3. 集群 p999 压测与超时/重试策略调优。
