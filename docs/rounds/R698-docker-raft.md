# R698 · 三节点 Raft 集群（Docker 容器，G20 推进）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（3 节点容器/ K8s）
> 结果：3 个 mq-rust broker 以 **Docker 容器**（离线 `docker import` 镜像、host network）组成 Raft 集群：选出 leader，官方 4.9.8 客户端直连写入，三容器均应用。K8s 多节点仍受环境限制。测试保持 279。

---

## 1. 环境

- Docker 守护进程手动启动：`dockerd --iptables=false --bridge=none`（无法拉取镜像，故离线组装 rootfs：busybox + glibc + broker 二进制，`docker import` 成 `mq-rust:raft`）；
- 容器使用 `--network host`，每个容器绑定不同端口：
  - broker1: remoting 21011 / raft 21201 / admin 21091
  - broker2: 21012 / 21202 / 21092
  - broker3: 21013 / 21203 / 21093
- raft peers：`1@127.0.0.1:21201,2@…:21202,3@…:21203`。

## 2. 实测（退出码 0）

```text
image: mq-rust:raft
leader=broker-1
RAW_SEND_SMOKE_OK
broker-1 count=1
broker-2 count=1
broker-3 count=1
DOCKER_RAFT_CLUSTER_OK leader=1
```

## 3. G20 容器矩阵状态

| 形态 | 状态 |
|---|---|
| Docker 单机（namesrv+broker） | ✅ R645 |
| k3s 单节点（host-network Pod） | ✅ R646 |
| **Docker 3 节点 Raft 集群** | ✅ **R698**（host network） |
| K8s 3 节点（3 Pod/3 节点） | ❌ registry 不可达 + 单机资源限制 |

说明：R698 的 3 节点是**容器化进程级**集群（host 网络、独立容器），不是 Kubernetes 多节点调度；K8s 多节点仍列为已知缺口。

## 4. 脚本

`scripts/docker-raft-cluster-smoke.sh`：
1. 构建离线镜像；
2. 启动 3 容器；
3. 轮询 `/raft/state` 等 leader；
4. 官方 4.9.8 `RawSendSmoke` 写入；
5. 三节点 `/index/query` 校验；
6. EXIT trap 删除容器。

## 5. 下一步

- R699：K8s 多节点最后一次尝试（netns 内 k3s agent 方案），若不可行则转入 G21–G23 说明性收尾与最终审计。
