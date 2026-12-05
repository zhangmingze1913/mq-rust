# R690 · 双向网络分区演练（netns 隔离，G19 收尾）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P3（netns 分区）
> 结果：用 **每个 broker 独立 network namespace + veth/bridge** 实现单机可隔离的 iptables 分区：leader 被双向丢包后，幸存节点选出新 leader 并接受写入，恢复后旧 leader 追平。测试保持 276。

---

## 1. 为什么需要 netns

R673 的 iptables 方案在单机上失败：规则是主机全局的，按端口丢包会同时阻断幸存节点之间的 Raft 流量。把每个 broker 放进独立 netns 后，iptables 规则只作用于该 netns，等价于"这台机器上的一个节点被网络隔离"。

## 2. 拓扑（`scripts/raft-netns-partition-smoke.sh`）

```text
br-rq (10.201.0.1/24)
 ├─ veth1 ─ rq1: 10.201.0.11  (broker 1, raft 11201)
 ├─ veth2 ─ rq2: 10.201.0.12  (broker 2, raft 11202)
 └─ veth3 ─ rq3: 10.201.0.13  (broker 3, raft 11203)
```

- broker 以 `ip netns exec rqN` 启动，监听各自 netns 地址；
- 分区：在 leader 的 netns 内 `iptables -I OUTPUT/INPUT ... DROP`（双向、按 peer 端口）；
- 恢复：`ip netns exec rqLeader iptables -F`；
- EXIT trap 清理 netns、bridge 与进程。

## 3. 实测（退出码 0）

```text
== phase 1: start cluster in netns
leader=broker-1
RAW_SEND_SMOKE_OK
== phase 2: partition broker-1 (bidirectional, netns-scoped)
new_leader=broker-3
RAW_SEND_SMOKE_OK
== phase 3: heal and wait for catch-up
== phase 4: verify all nodes
broker-1 count=2
broker-2 count=2
broker-3 count=2
RAFT_NETNS_PARTITION_SMOKE_OK leader=1 new_leader=3
```

## 4. G19 故障语义矩阵（最终）

| 场景 | 状态 |
|---|---|
| 进程崩溃（kill -9） | ✅ R671 |
| 无响应节点（SIGSTOP） | ✅ R672 |
| 双向网络分区（netns + iptables） | ✅ **R690** |
| 3 节点选主 + 复制 | ✅ R670 |
| K8s 多节点（3 Pod/3 节点） | ❌ 受单机资源与 registry 限制 |

## 5. 下一步

- R691：K8s 多节点再尝试（kind/k3s 3 节点），或做 120 轮阶段小结；也可推进管理命令 admin 全覆盖 / 307 真代理。
