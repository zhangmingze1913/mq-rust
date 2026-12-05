# R673 · 网络分区演练脚本（单机 loopback 限制说明）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G19（分区语义）
> 结果：新增 `scripts/raft-partition-smoke.sh`（iptables 双向分区），但在**单机共享 loopback** 环境下无法做到"只隔离一个进程"——实测 survivor 也无法互连，未选出新 leader。分区语义在多主机/多 netns 环境才可验证，已如实记录。测试保持 265。

---

## 1. 设计

脚本对 leader 节点执行双向丢包：

```text
iptables -I INPUT  -s 127.0.0.1 -p tcp --dport <leader_raft_port> -j DROP
iptables -I INPUT  -s 127.0.0.1 -p tcp --sport <peer_raft_port>  -j DROP
iptables -I OUTPUT -d 127.0.0.1 -p tcp --dport <peer_raft_port>  -j DROP
```

随后等待新 leader、在新 leader 写入、恢复规则并验证追平；EXIT trap 负责清理规则与进程。

## 2. 实测与根因

```text
leader=broker-1
RAW_SEND_SMOKE_OK
== phase 2: partition leader broker-1 bidirectionally
PARTITION_NO_LEADER
```

根因：3 个 broker 都在**同一台主机、同一个 loopback** 上，iptables 规则是**全局的**——按端口丢包会同时阻断 survivor 之间的 Raft 流量，两个幸存节点也无法组成多数派，因此不会选出新 leader。这不是 Raft 实现问题，而是单机拓扑限制。

可选的正解：

1. 每个 broker 独立 **network namespace** + veth（`ip netns`），在 leader 的 netns 内做 iptables；
2. 多主机部署（每个 broker 一台机器），脚本按主机维度应用规则——当前脚本正是为这种环境准备的；
3. 先在单机用 R671（kill -9）/R672（SIGSTOP）覆盖崩溃与失联语义。

## 3. G19 故障矩阵

| 场景 | 状态 |
|---|---|
| 进程崩溃（kill -9） | ✅ R671 |
| 无响应节点（SIGSTOP） | ✅ R672 |
| 双向网络分区 | 🟡 脚本就绪（`raft-partition-smoke.sh`），需多主机/netns 才能执行 |
| K8s 多节点 | ❌ 受单机资源与 registry 限制 |

## 4. 下一步

- R674：netns 版分区演练（`ip netns` + veth），或进入 **G 清单阶段复核与归档**。
