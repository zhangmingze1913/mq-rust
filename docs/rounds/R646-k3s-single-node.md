# R646 · Kubernetes（k3s 单节点）容器验证

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G20（容器矩阵）
> 结果：WSL 内下载 k3s 二进制并启动单节点集群（node Ready），把本地构建的 pause 与 mq-rust 镜像导入 containerd，以 host-network Pod 运行 namesrv/broker，官方 4.9.8 SDK **3 发 3 收通过**。测试保持 238。

---

## 1. 环境

| 项 | 结果 |
|---|---|
| k3s | 从 GitHub Release 直接下载 `k3s v1.29.0+k3s1`（约 60MB，可下载；`get.k3s.io` 超时） |
| 集群 | `k3s server --disable traefik,servicelb,metrics-server,local-storage`；无 systemd 手动启动，**node Ready** |
| Docker Hub | 仍不可达 → k3s 内置镜像不足以拉起 coredns（`rancher/mirrored-coredns-coredns` 拉取超时） |
| 影响 | host-network Pod 不需要 CNI/DNS，因此 coredns 的失败不影响本次验证 |

## 2. 镜像导入（绕开 registry）

1. **pause 镜像**：用 busybox 构造 `rancher/mirrored-pause:3.6`（`CMD ["/bin/sleep","infinity"]`），`docker save` 后 `k3s ctr images import`；
2. **mq-rust 镜像**：busybox + 两个二进制 + glibc 库（与 R645 相同的离线 rootfs），`docker import` → `docker save` → `k3s ctr images import`。

## 3. 部署与验证

`deploy/k8s/smoke-pods.yaml`：两个 `hostNetwork: true` 的 Pod：

- `mq-namesrv` → `127.0.0.1:20877`
- `mq-broker` → `127.0.0.1:21877`，注册到上述 namesrv

`scripts/k8s-smoke.sh` 自动完成：确保 k3s 运行 → 导入两个镜像 → apply → `kubectl wait Ready` → 官方 4.9.8 SDK 3 发 3 收 → 清理 Pod。

实测：

```text
NAME         READY   STATUS    RESTARTS   AGE
mq-broker    1/1     Running   0          3s
mq-namesrv   1/1     Running   0          3s
SENT ... status=SEND_OK ×3
RECEIVED sdk4-body-1 / sdk4-body-2 / sdk4-body-0
SDK4_SMOKE_OK
k3s smoke passed (namesrv 20877, broker 21877)
K8S_EXIT=0
```

## 4. 意义

- [33 计划](../33-对标复评与实施计划.md) G20 更新为：**Docker 单机 ✅、k3s 单节点 ✅**；只差多节点（kind/k3s 3 节点）——受“registry 不可达 + 单机资源”限制；
- 为生产部署清单（`deploy/k8s`）提供已验证的最小拓扑与镜像导入方法。

## 5. 遗留

| 项 | 说明 |
|---|---|
| 3 节点集群 | kind/k3s 多节点需要可拉取镜像或更完整的离线导入流程，未验证 |
| CNI/Service | 当前 hostNetwork；ClusterIP/Service、跨节点路由未验证 |
| 生产安全 | Pod 以 root + hostNetwork 运行；未加 securityContext / 资源限制 |
| coredns | registry 不可达时 kube-system coredns 处于 ImagePullBackOff（host-network Pod 不受影响） |

## 6. 下一步

- R647：整理 5.x RPC 覆盖矩阵（33 个 RPC × 已测场景）与 G 清单最终状态，产出“对标收官”文档；或继续多节点/Service 拓扑验证。
