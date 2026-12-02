# R496 · 真实 kind 集群 3→4→3 扩缩容成功

> 日期：2026-12-03  
> 结果：kind v1.30.0 单节点集群上部署 `raft3-dynamic.yaml`，`scale-raft.sh add 4` 与 `remove 3` 均成功，members 从 `[1,2,3]` → `[1,2,3,4]` → `[1,2,3]`。

---

## 1. 环境

```text
kind v0.23.0
kindest/node:v1.30.0
单节点 kind（mq1-control-plane）
mq-rust:latest 已 kind load
```

> 单节点无法满足 `raft3-dynamic.yaml` 的 required podAntiAffinity，
> 测试用 `/tmp` 副本移除了该 anti-affinity；其余清单未改。

## 2. 部署

```text
kubectl apply -f raft3-test.yaml
namespace/mq-rust created
service/mq-rust-namesrv created
deployment.apps/mq-rust-namesrv created
service/mq-rust-broker created
statefulset.apps/mq-rust-broker created

3 个 broker + namesrv 全部 Ready
```

## 3. 扩容

```text
sh deploy/k8s/scale-raft.sh add 4
== scaling mq-rust-broker to 4 ==
statefulset.apps/mq-rust-broker scaled
partitioned roll out complete: 4 new pods have been updated...
leader: pod=mq-rust-broker-0 id=1
== add node 4 ==
{"added":4}
== final state ==
members:[1,2,3,4]
```

## 4. 缩容

```text
sh deploy/k8s/scale-raft.sh remove 3
statefulset.apps/mq-rust-broker scaled
leader: pod=mq-rust-broker-0 id=1
== remove node 4 ==
{"removed":4}
== final state ==
members:[1,2,3]
```

## 5. 意义

- `scale-raft.sh` 在真实 K8s 上跑通：scale、找 leader、`/raft/add`、`/raft/remove`；
- 验证 R436（只 1 号建群）与 R437（ReplaceAllVoters）在 K8s 环境成立；
- 3→4→3 成员变化符合预期。

## 6. 边界

- 单节点 kind，移除了 anti-affinity；
- 3 节点 kind 创建失败（worker join API timeout），未做多节点调度验证；
- 未在 K8s 内跑 FullLink 压测；
- PVC/namesrv 路由未验证。

## 7. 质量门禁

```text
workspace: 138 项通过（代码未变）
```
