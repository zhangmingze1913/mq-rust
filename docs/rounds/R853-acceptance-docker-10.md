# R853 · 容器回归：acceptance docker（334 项 + 故障切换）

> 日期：2026-12-06
> 计划来源：R851/R852（F2 直读）后的容器矩阵复验
> 结果：`acceptance.sh docker`（21:07:49Z–21:10:45Z）全绿，含 3 节点选主与 leader 故障切换（new_leader=3）。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE docker_raft=PASS
ACCEPTANCE_OK mode=docker
```

```text
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 2. 结论

- F2 直读改动（`commitlog/` 映射、预分配段读取）在容器矩阵下无回归；
- 1.0 容器门槛（单机 Docker/k3s + 3 节点 Docker + 故障切换）持续通过；
- 与 R852 的 full 回归互补：一个覆盖迁移/直读，一个覆盖集群与故障切换。

## 3. 下一步

- R854：剩余已知限制梳理（K8s 多节点环境、异步锁竞争、p999 裸机）与收尾评估；
- 或做 `index/` 复用的收益评估（F2 可选项）。
