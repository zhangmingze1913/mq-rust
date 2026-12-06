# R848 · F3 可行性评估：K8s 多节点与 k3s 单节点 Raft 部署

> 日期：2026-12-06
> 计划来源：docs/40 F3
> 结果：多节点仍受环境限制（无法拉取节点/系统镜像）；单节点 k3s 尝试暴露了离线镜像与清单差异，新增 `raft3-emptydir.yaml` 测试覆盖。

---

## 1. 环境事实

| 项 | 结果 |
|---|---|
| `k3s` 二进制 | 已安装（v1.29.0+k3s1），`k3s server` 可启动，节点 Ready |
| Docker Hub | 不可达（无代理） |
| 镜像 | 本地仅有 `mq-rust:local`、`mq-rust:raft`、`rancher/mirrored-pause:3.6` |
| k3s 系统 Pod | `coredns`/`local-path-provisioner`/`metrics-server` 均 `ImagePullBackOff` |

## 2. 尝试与发现

1. `k3s server` 启动成功，`kubectl get nodes` → Ready（42h 旧集群）；
2. 将 `mq-rust:local` 重打为 `mq-rust:latest` 并 `k3s ctr images import` 成功；
3. `deploy/k8s/raft3.yaml` 的 PVC 依赖 local-path provisioner（因镜像缺失不可用）→ 生成 **`deploy/k8s/raft3-emptydir.yaml`**（PVC 换 emptyDir，仅离线测试用）；
4. 首次 apply 后 Pod `CrashLoopBackOff`：`/usr/local/bin/mq-broker: not found`——镜像来自 `deploy/docker/Dockerfile`（二进制在 `/app`），而清单按 `deploy/Dockerfile`（`/usr/local/bin`）编写；测试覆盖中改为 `/app` 路径；
5. 清理时 `kubectl delete -f raft3-emptydir.yaml` 连同 Namespace 删除，namespace 卡在 `Terminating`（k3s 系统组件不可用），集群需重启清理。

## 3. 结论

- **K8s 多节点**：仍为环境受限（无法获取节点镜像与系统镜像）；未完成多节点调度/网络验证；
- **单节点 k3s**：可启动但与 1.0 无关的系统组件不可用，PVC 路径不可用；emptyDir 覆盖可用于无 StorageClass 的离线集群验证；
- 发现并记录了镜像路径与清单的差异，已在测试覆盖中修正（未改生产清单，因为 `deploy/Dockerfile` 确实使用 `/usr/local/bin`）。

## 4. 交付

- 新增 `deploy/k8s/raft3-emptydir.yaml`（注释标明"仅测试，不用于持久化验证"）；
- 本文件记录环境事实与阻塞项，供有网络的 K8s 环境复现；
- docs/40 F3 更新为"环境受限，保留清单与测试覆盖"。
