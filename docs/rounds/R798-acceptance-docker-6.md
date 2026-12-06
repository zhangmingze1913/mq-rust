# R798 · 容器回归：acceptance docker（323 项 + 故障切换）

> 日期：2026-12-06
> 计划来源：容器门槛轮换复验（上次 R788）
> 结果：`acceptance.sh docker`（08:04:11Z–08:07:08Z）全绿，含 3 节点选主与 leader 故障切换（new_leader=2）。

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
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=2
```

## 2. 结论

- R791–R797 的请求码与代理改动在容器矩阵下无回归；
- 故障切换新 leader 本轮为 2（此前多为 3），说明选主不依赖固定节点序号；
- 1.0 容器门槛（单机 Docker/k3s + 3 节点 Docker + 故障切换）持续通过。

## 3. 下一步

- R799：终审归档到 323 项；或 327 评估与收尾观察。
