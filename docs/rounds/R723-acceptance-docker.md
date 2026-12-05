# R723 · 验收 `docker` 模式全绿（3 节点集群 + 故障切换）

> 日期：2026-12-06
> 计划来源：[R722](../rounds/R722-acceptance-full-2.md)（把 Docker 阶段纳入同一命令）
> 结果：`scripts/acceptance.sh docker` 全阶段通过，包含 Docker 3 节点 Raft 集群与 leader 故障切换。测试 292 不变。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP        # WSL 无 PowerShell；Windows 侧 check-docs 通过
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE docker_raft=PASS      # 3 容器选主 + 写入 + 删除 leader 容器后重选/写入
ACCEPTANCE_OK mode=docker
```

- `docker_raft` 阶段调用 `scripts/docker-raft-cluster-smoke.sh`：离线镜像、三容器选主、官方 4.9.8 客户端写入、三节点复制、删除 leader 容器后的新 leader 写入与复制。
- 运行前自动启动 `dockerd --iptables=false --bridge=none`（若未运行）。

## 2. 意义

1.0 门槛第 4 项（容器矩阵）在**同一条验收命令**下覆盖：单机 Docker/k3s（历史脚本）+ 3 节点 Docker + 故障切换；剩余 K8s 多节点仍为环境受限项（R699 结论）。

## 3. 下一步

- R724：最终状态归档（更新 docs/36 覆盖 R571–R723、release notes 数字），或继续边界测试。
