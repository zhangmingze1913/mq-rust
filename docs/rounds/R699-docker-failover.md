# R699 · 容器化 leader 故障切换 + K8s 多节点结论

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（K8s 3 节点 / 容器矩阵）
> 结果：Docker 3 节点集群追加 **leader 容器故障切换**：删除 leader 容器后剩余两节点选出新 leader、新 leader 接受写入、两节点均应用新消息（`count=2`）。K8s 多节点在本环境**不可行**，给出结论与依据。测试保持 279。

---

## 1. 容器故障切换（R698 脚本扩展）

在 R698 的 3 容器集群（host network、离线镜像）之后新增：

1. `docker rm -f raft-broker-<leader>`；
2. 轮询剩余容器的 `/raft/state`，等待**新 leader**（≠旧）；
3. 官方 4.9.8 客户端向新 leader 写入 `docker-msg-2`；
4. 校验两个幸存容器 `/index/query` 的 `count>=2`。

### 实测（退出码 0）

```text
image: mq-rust:raft
leader=broker-1
RAW_SEND_SMOKE_OK
broker-1 count=1
broker-2 count=1
broker-3 count=1
DOCKER_RAFT_CLUSTER_OK leader=1
new_leader=broker-2
RAW_SEND_SMOKE_OK
broker-2 count=2
broker-3 count=2
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=2
```

## 2. K8s 多节点：本环境不可行（结论）

| 尝试路径 | 阻塞原因 |
|---|---|
| kind / k3d | 需要 `node` 镜像，Docker Hub 不可达且无法离线组装（kubelet/systemd/节点镜像依赖复杂） |
| 单机 k3s server + 2 agent | 同一主机共享 containerd socket（`/run/k3s/...` 固定）与 cgroup/kubelet 固定端口 10250，无 per-agent 隔离 |
| netns 内 k3s agent | k3s 不支持为每个 agent 指定独立 embed containerd socket/数据目录组合；多 agent 仍会争用固定路径与端口 |
| 多主机 | 环境只有一台 WSL 实例 |

因此 K8s **多节点**（3 Pod/3 节点）标注为环境受限的已知缺口；单节点 k3s（R646）与 Docker 3 节点（R698–R699）已覆盖容器化集群能力。

## 3. G19/G20 最终矩阵

| 场景 | 状态 |
|---|---|
| Docker 单机（namesrv+broker） | ✅ R645 |
| k3s 单节点 | ✅ R646 |
| Docker 3 节点选主 + 复制 | ✅ R698 |
| **Docker 3 节点 leader 故障切换** | ✅ **R699** |
| Raft 崩溃/失联/netns 分区（进程级） | ✅ R671/R672/R690 |
| K8s 多节点 | ❌ 环境受限（见 §2） |

## 4. 下一步

- R700：**130 轮收官审计**（测试/脚本/SDK/文档全量复核，1.0 门槛逐项对照），作为阶段里程碑。
