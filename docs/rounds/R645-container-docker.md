# R645 · 容器化验证：Docker 离线镜像 + 官方 SDK 收发

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G20（容器矩阵）
> 结果：在 WSL 内启动 Docker daemon，**不依赖 Docker Hub** 组装最小 rootfs 并 `docker import` 出镜像；以 `--network host` 运行 namesrv + broker，官方 4.9.8 SDK 在容器环境完成 **3 发 3 收**。测试保持 238。

---

## 1. 环境探测

| 项 | 结果 |
|---|---|
| Docker | 初始未安装；`apt-get install docker.io` 成功 |
| dockerd | 手动启动（WSL 无 systemd）：`dockerd --iptables=false --bridge=none`，2s 内就绪 |
| Docker Hub | **不可达**（`registry-1.docker.io` 连接超时），`docker run hello-world` 失败 |
| 结论 | 可以用 Docker 运行本地镜像，但无法拉取任何基础镜像 |

## 2. 离线镜像方案

`scripts/container-smoke.sh`：

1. 构建 `mq-namesrv`/`mq-broker`（debug）；
2. 组装最小 rootfs：`busybox-static` + 两个二进制 + `ldd` 列出的 glibc 库 + ELF 解释器；
3. `tar | docker import - mq-rust:local`（无需 registry）；
4. `docker run --network host` 启动 namesrv（随机端口）与 broker（注册到该 namesrv，`--register-interval-ms 2000`）；
5. 用官方 `rocketmq-client:4.9.8` 做 3 发 3 收；
6. 退出时清理容器与临时 rootfs。

另提供 `deploy/docker/Dockerfile`（标准 `rust:1-bookworm` → `debian:bookworm-slim` 多阶段构建），供能访问 Docker Hub 的环境使用。

## 3. 实测

```text
$ scripts/container-smoke.sh 20876
image: mq-rust:local
app-broker-147991 Up Less than a second
SENT ... status=SEND_OK ×3
RECEIVED sdk4-body-1 / sdk4-body-2 / sdk4-body-0
SDK4_SMOKE_OK
container smoke passed (namesrv 20876, broker 21876)
CONTAINER_EXIT=0
```

## 4. 意义

- G20 的“Docker 不可用”结论更新为：**单机 Docker 容器验证通过**（离线镜像路径）；
- 容器内 broker 与宿主机 SDK 通过 host 网络互通，注册/路由/收发链路完整；
- 为后续 K8s/Kiri 提供可复用的镜像与脚本基础。

## 5. 遗留

| 项 | 说明 |
|---|---|
| Kubernetes / Kiri | 仍未验证；需要可拉取镜像的 registry 或本地镜像导入到节点（k3s `ctr images import` 可行，待下轮尝试） |
| 镜像内容 | 离线镜像含 glibc 与 busybox，非最小化；正式镜像用 `deploy/docker/Dockerfile` |
| gRPC/TLS 容器 | 本脚本只验证 Remoting；5.x gRPC 需要证书挂载，未纳入 |
| 权限 | 容器以 root 运行、host 网络；生产需非 root + bridge/Service |

## 6. 下一步

- R646：尝试 k3s 单节点（`--docker` 或 `ctr images import` 本地镜像）部署两个 Pod 并跑同一 SDK 冒烟；失败则记录阻塞证据并转覆盖矩阵收尾。
