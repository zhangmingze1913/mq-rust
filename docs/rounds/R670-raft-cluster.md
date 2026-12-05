# R670 · 三节点 Raft 集群验证（G19）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G19（部署/领导权验证）
> 结果：在单机启动 **3 个 mq-rust broker 组成 Raft 集群**，成功选出 leader，官方 4.9.8 remoting 客户端直连 leader 发送成功，**三个节点都应用了该消息**。测试保持 265。

---

## 1. 集群编排（`scripts/raft-cluster-smoke.sh`）

| 节点 | remoting | raft | admin | 存储 |
|---|---|---|---|---|
| 1 | 11011 | 11201 | 19091 | `/tmp/raft-cluster/store-1` |
| 2 | 11012 | 11202 | 19092 | `…/store-2` |
| 3 | 11013 | 11203 | 19093 | `…/store-3` |

统一参数：`--raft-id i --raft-peers 1@…:11201,2@…:11202,3@…:11203`，节点 1 负责初始化成员（`.raft-initialized` 标记，重启不重复初始化）。

## 2. 实测

```text
waiting for a raft leader
leader=broker-1
RAW_SEND code=0 remark=
RAW_SEND_SMOKE_OK
verifying replication on all three nodes
broker-1 count=1
broker-2 count=1
broker-3 count=1
RAFT_CLUSTER_SMOKE_OK
RAFT_EXIT=0
```

- leader 由 `/raft/state` 的 `"leader":1` 判定（openraft 把 leader 序列化为 node id 数字——首版脚本误判为对象，已修正）；
- 发送使用新增的 `tools/sdk-smoke-4x/RawSendSmoke.java`（官方 4.9.8 `NettyRemotingClient`，直接 `SEND_MESSAGE`，无 namesrv）；
- 复制验证：各节点 admin `/index/query?topic=raft-topic` 均返回 `count=1`。

## 3. 与 G19 的关系

G19 原缺口是"真集群复验"：本轮完成**进程级 3 节点 Raft 集群**（领导权、写入、复制），并配合 R658 的 `/ready` 领导权探针。K8s 多节点（3 个 Pod 跨节点）仍未验证，受单机 WSL 资源与 registry 限制。

## 4. 仍存差距

| 项 | 说明 |
|---|---|
| K8s 多节点 | 3 Pod/3 节点 k3s 未验证 |
| 故障注入 | 未演练 leader 宕机/网络分区后的重新选举 |
| 性能 | 未测 3 节点写放大/延迟 |

## 5. 下一步

- R671：leader 故障切换演练（kill leader 后新 leader 选出并继续写入），或 K8s 多节点尝试。
