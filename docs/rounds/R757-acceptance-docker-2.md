# R757 · 回归确认：acceptance docker 全绿（307 项 + 3 节点故障切换）

> 日期：2026-12-06
> 计划来源：1.0 容器门槛的定期复验
> 结果：`scripts/acceptance.sh docker` 全绿（08:35:44Z–08:38:37Z）：gate（307 项）、4.9.8/5.x/lazy SDK、admin_smoke、100k 迁移、docker_raft。日志含 `DOCKER_RAFT_CLUSTER_OK leader=1` 与 `DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3`。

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

## 2. 日志校验

```text
TOTAL_PASSED=307
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

- 三容器选主成功；
- 删除 leader 容器后新 leader=3，复制继续。

## 3. 说明

自动拉起 `dockerd --iptables=false --bridge=none`；离线镜像导入后运行 3 节点集群。

## 4. 结论

R755 的 ACL 运行时变更与 R756 的回归结论在容器矩阵下同样成立；1.0 容器门槛（单机 Docker/k3s + 3 节点 Docker + 故障切换）保持通过。

## 5. 下一步

- R758：终审归档到 307 项；或继续管理码保真/边界测试。
