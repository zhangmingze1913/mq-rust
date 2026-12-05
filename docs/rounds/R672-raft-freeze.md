# R672 · 失联节点演练（SIGSTOP 冻结 leader）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G19（故障语义收尾）
> 结果：冻结（SIGSTOP）leader 后，其余节点在超时后选出新 leader 并接受写入；解冻后原 leader 自动降级并追平日志，三节点一致。测试保持 265。

---

## 1. 为什么用 SIGSTOP

本轮目标是无响应节点（等价于单向网络不可达）：进程仍在、socket 仍开，但**不响应心跳/AppendEntries**。相比 iptables，SIGSTOP 不依赖内核模块、不会误伤其他端口，适合在单机 WSL 中稳定复现"失联"语义（真正的双向分区丢包仍待补）。

## 2. 演练（`scripts/raft-freeze-smoke.sh`）

1. 启动 3 节点集群，等 leader；官方 4.9.8 客户端发 `msg-1`；
2. `kill -STOP` 冻结 leader；
3. 轮询存活节点，等待**新 leader**（≠旧 leader）；
4. 向新 leader 发 `msg-2`；
5. `kill -CONT` 解冻旧 leader，轮询 `/index/query` 直到 `count>=2`；
6. 校验三节点最终 `count==2`。

## 3. 实测

```text
== phase 1: start cluster
leader=broker-1
RAW_SEND_SMOKE_OK
== phase 2: freeze leader broker-1 (SIGSTOP)
new_leader=broker-3
RAW_SEND_SMOKE_OK
== phase 3: resume broker-1 and wait for catch-up
== phase 4: verify all nodes
broker-1 count=2
broker-2 count=2
broker-3 count=2
RAFT_FREEZE_SMOKE_OK leader=1 new_leader=3
FREEZE_EXIT=0
```

要点：解冻后的原 leader **没有**继续以 leader 身份接受写入，而是降级并通过日志追平（三节点 count 一致即证明）。

## 4. G19 故障语义矩阵

| 场景 | 状态 |
|---|---|
| 进程崩溃（kill -9） | ✅ R671 |
| 无响应节点（SIGSTOP） | ✅ R672 |
| 双向网络分区（iptables 丢包） | ❌ 未演练 |
| K8s 多节点部署 | ❌ 未验证 |

## 5. 下一步

- R673：iptables 双向分区演练，或 100+ 轮阶段总结（G 清单复核 + 1.0 差距）。
