# R587 · M4.4：部署接线与健康语义（G19 上半）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M4 第 4 项（G19）
> 结果：新增 `/ready`（被 fence 的 broker 返回 503），readiness 探针从 `/health` 切到 `/ready`；5 个 Raft 清单补 `--leader-lease`；镜像安装 `bash`；新增无需集群的 `scripts/check-deploy.ps1` 静态校验。测试仍为 174 项（扩展既有用例断言）。

---

## 1. 问题（复评证据）

审计 `audit-2026-12-ha.md §1.5/§3`：

- `deploy/` 清单里 `--controller-url / --fence-url / --replica-listen / --leader-lease / --sync-replicate` 命中数为 0；
- `/health` 恒 200：被 fence（read-only）的 broker 仍会被 Service 当成就绪继续接流量；
- 镜像基于 `debian-slim` 只装 `ca-certificates`，没有 `bash`，而 `deploy/k8s/scale-raft.sh` 用 `bash -c`，在官方镜像里必然失败。

## 2. 实现

### 2.1 健康语义（`crates/mq-broker/src/admin.rs`）

| 端点 | 语义 |
|---|---|
| `/health` | **liveness**：进程存活即 200（保持原行为，被 fence 不重启） |
| `/ready`（新） | **readiness**：`read_only=false` → `200 {"ready":true}`；`read_only=true` → `503 {"ready":false,"reason":"fenced"}` |

测试：扩展 `controller_admin.rs` 的 `controller_fence_and_status` —— fence 后 `/ready` 必须 503 且 `/health` 仍 200；unfence 后 `/ready` 200。

### 2.2 清单接线（`deploy/k8s/*.yaml`）

- 所有带 `httpGet` readinessProbe 的清单改为 `path: /ready`（liveness 仍 `/health`）：
  `mq-rust.yaml`、`raft3.yaml`、`raft4.yaml`、`raft3-dynamic.yaml`、`raft4-multi.yaml`、`full-link-k3s.yaml`。
- 5 个 Raft 清单在 `--namesrv-admin` 后补 `--leader-lease`，让 broker 使用 namesrv 的 leader 租约路由（原清单已有 `--raft-*` 与 `--namesrv-admin`）。
- 说明：`--replica-listen/--sync-replicate/--fence-url` 属于**传统主从**路径；Raft 模式下复制由 Raft 日志完成，强加这些参数会造成“双重复制”误导，因此在 Raft 清单中不接，主从清单（`mq-rust.yaml`）保持原样并在计划中列为待决策项。

### 2.3 镜像（`deploy/Dockerfile`）

- 运行时阶段 `apt-get install ... ca-certificates bash`，`scale-raft.sh` 等脚本可在容器内执行。

### 2.4 静态校验（`scripts/check-deploy.ps1`，新）

不需要 kubeconform/集群即可检查：
1. Dockerfile 运行时阶段包含 `bash`；
2. 每个 `httpGet` readinessProbe 指向 `/ready`，livenessProbe 保持 `/health`；
3. 5 个 Raft 清单都包含 `--raft-peers`、`--namesrv-admin`、`--leader-lease`。

实测：`deploy checks: OK`。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 174 passed / 0 failed（扩展断言，无新增用例数）
powershell scripts/check-deploy.ps1 → deploy checks: OK
```

## 4. 未完成（G19/G20）

| 项 | 说明 |
|---|---|
| 真集群复验 | 无 Docker/K8s 运行时；`kubeconform` 与 kind 三节点仍需容器环境 |
| anti-affinity 生效验证 | `preferredDuringScheduling` 在单节点 kind 上无法验证 |
| 主从清单参数决策 | `mq-rust.yaml`（非 Raft）是否启用 `--sync-replicate/--replica-listen` 需要按“主从模式是否保留”决定 |
| 镜像构建验证 | Dockerfile 改动未在真实 docker build 中验证 |
| `/ready` 与 Raft 角色 | 目前只看 fence 标志；更严格应对“非 leader 且无 read 能力”返回 503（跟随者仍可读，暂不区分） |

## 5. 下一步

- R588：M4.3——主从/quorum 语义（G10：按位点 ack、重连 offset 协商/截断）或 G19 剩余项的容器内验证（取决于 Docker 环境是否恢复）。
