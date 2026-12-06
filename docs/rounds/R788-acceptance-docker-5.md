# R788 · 容器回归：acceptance docker（318 项 + 故障切换）

> 日期：2026-12-06
> 计划来源：容器门槛轮换复验（上次 R777）
> 结果：`acceptance.sh docker`（06:42:33Z–06:45:45Z）全绿，含 3 节点选主与 leader 故障切换（new_leader=3）。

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

集群日志：

```text
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 2. 结论

- R785–R787（220 时间戳、测试竞态根因、重试上限）在容器矩阵下无回归；
- 1.0 容器门槛（单机 Docker/k3s + 3 节点 Docker + 故障切换）持续通过；
- 与 R787 的无重试 full 一致。

## 3. 下一步

- R789：终审归档到 318 项；或继续边界测试。
