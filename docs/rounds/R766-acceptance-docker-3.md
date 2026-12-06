# R766 · 容器回归：acceptance docker 全绿（311 项）

> 日期：2026-12-06
> 计划来源：容器门槛轮换复验（上次 R757，307 项）
> 结果：`scripts/acceptance.sh docker` 全绿（02:02:13Z–02:05:17Z）：gate（311 项）、三 SDK、admin_smoke、100k 迁移、docker_raft；`DOCKER_RAFT_CLUSTER_OK leader=1`、`DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3`。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE docker_raft=PASS
ACCEPTANCE_OK mode=docker
```

## 2. 集群日志

```text
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 3. 结论

R761–R765 的改动（PULL commitOffset、commitLogDirCapacity、303/45 管理码）在容器矩阵下无回归；1.0 容器门槛（单机 Docker/k3s + 3 节点 + 故障切换）继续保持通过。

## 4. 下一步

- R767：终审归档；或 namesrv 侧 322/224 管理码。
