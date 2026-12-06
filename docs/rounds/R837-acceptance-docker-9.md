# R837 · 容器回归：acceptance docker（331 项 + 故障切换）

> 日期：2026-12-06
> 计划来源：R832–R836 后的容器矩阵复验
> 结果：`acceptance.sh docker`（17:30:13Z–17:33:25Z）全绿，含 3 节点选主与 leader 故障切换（new_leader=3）。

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

- 回复消息链路、mq-tc 去抖与配置化改动在容器矩阵下无回归；
- 1.0 容器门槛（单机 Docker/k3s + 3 节点 Docker + 故障切换）持续通过。

## 3. 下一步

- R838：评估并推进 F2（CQ/索引二进制迁移）或 F3（K8s 多节点）；
- 或再做一轮性能复测（同批次对照）验证当前代码。
