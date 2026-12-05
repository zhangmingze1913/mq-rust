# R671 · Raft leader 故障切换演练（G19）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G19（故障语义）
> 结果：3 节点集群中 `kill -9` leader → 剩余节点选出新 leader → 新 leader 继续接收写入 → 旧 leader 重启后自动追平日志，最终三节点消息数一致。测试保持 265。

---

## 1. 演练步骤（`scripts/raft-failover-smoke.sh`）

1. 启动 3 节点集群，等待 leader；
2. 官方 4.9.8 客户端（`RawSendSmoke`）向 leader 发送 `msg-1`；
3. `kill -9` leader 进程；
4. 轮询存活节点的 `/raft/state`，等待**新 leader**（且不等于旧 leader）；
5. 向新 leader 发送 `msg-2`；
6. 重启旧 leader（同一 store），轮询其 `/index/query` 直到 `count>=2`；
7. 校验三节点最终 `count==2`。

## 2. 实测

```text
== phase 1: start cluster
leader=broker-1
RAW_SEND_SMOKE_OK
== phase 2: kill leader broker-1
new_leader=broker-3
RAW_SEND_SMOKE_OK
== phase 3: restart broker-1 and wait for catch-up
== phase 4: verify all nodes
broker-1 count=2
broker-2 count=2
broker-3 count=2
RAFT_FAILOVER_SMOKE_OK leader=1 new_leader=3
```

- 首次运行失败原因：重启步骤在 `cd tools/sdk-smoke-4x` 之后仍用相对路径 `./target/debug/mq-broker` → 进程未启动；改为 `$ROOT/target/debug/mq-broker` 后通过。

## 3. G19 状态

| 项 | 状态 |
|---|---|
| 部署清单 probes | ✅ R587 |
| `/ready` 接 Raft 领导权 | ✅ R658 |
| 3 节点选主 + 写入 + 复制 | ✅ R670 |
| leader 故障切换 + 重启追平 | ✅ R671 |
| K8s 多节点（3 Pod/3 节点） | ❌ 受单机资源与 registry 限制 |

## 4. 仍存差距

- 网络分区（非进程崩溃）下的选举/脑裂防护未演练；
- K8s 多节点部署未验证；
- 切换期间客户端重试语义未做端到端时延统计。

## 5. 下一步

- R672：网络分区演练（iptables 丢包）或 K8s 多节点尝试；也可转 100 轮阶段总结与 1.0 差距复核。
