# R942 · 版本一致性：三个二进制、/version 与镜像标签统一为 0.9.0-rc.1

> 日期：2026-12-08
> 目标：文档与代码的版本口径完全一致
> 结果：`mq-tc` 新增 `--version`；`mq-broker`/`mq-namesrv`/`mq-tc` 均输出 **0.9.0-rc.1**；`GET /version` 返回同值；Dockerfile 增加 `ARG VERSION` + OCI label；审计文档中过期的 `0.1.0` 注记修正。

---

## 1. 发现与修正

| 项 | 状态 | 处置 |
|---|---|---|
| `Cargo.toml` / `Cargo.lock` | 已为 0.9.0-rc.1（R939） | 无需改动 |
| `mq-broker --version` | `mq-broker 0.9.0-rc.1` | 验证通过 |
| `mq-namesrv --version` | `mq-namesrv 0.9.0-rc.1` | 验证通过 |
| `mq-tc --version` | **此前不支持**，会直接启动服务 | **新增** `--version` / `-V`，输出 `mq-tc 0.9.0-rc.1` |
| `GET /version` | `{"service":"mq-broker","version":"0.9.0-rc.1"}` | 验证通过 |
| gRPC health / admin 版本 | 取自 `CARGO_PKG_VERSION` | 自动一致 |
| `deploy/Dockerfile` | 无版本元数据 | 新增 `ARG VERSION=0.9.0-rc.1` + `org.opencontainers.image.version` label |
| `deploy/docker-compose*.yml` | `mq-rust:0.9.0-rc.1` | 已一致 |
| k8s 清单 | `mq-rust:latest`（kind 本地加载流程） | 保留，docs/48 §6 说明用途差异 |
| `scripts/build-dist.ps1` / `check-docs.ps1` | 0.9.0-rc.1 | 已一致 |
| docs/research 审计注记 | 仍写工作区 0.1.0 | 更新为"审计时 0.1.0，R939 起统一 0.9.0-rc.1" |

## 2. 验证

```text
mq-broker --version   → mq-broker 0.9.0-rc.1
mq-namesrv --version  → mq-namesrv 0.9.0-rc.1
mq-tc --version       → mq-tc 0.9.0-rc.1
GET /version          → {"service":"mq-broker","version":"0.9.0-rc.1"}
GET /health           → ok
docs consistency      → OK (tests=341, round=R942)
```

代码回归（mq-tc 改动）：fmt/clippy/341 项测试通过；`acceptance.sh quick` gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0，TOTAL=341）。

## 3. 文档

- [docs/48](../48-文档一致性核对.md) §6 新增"版本一致性矩阵"（13 个入口与证据）；
- README 轮次表、docs/33、CHANGELOG 同步 R942。

## 4. 说明

- 本机未构建 Docker 镜像，Dockerfile 的 `ARG VERSION`/label 属声明式改动，未做镜像级验证；
- 若后续升级版本，需要同步：`Cargo.toml`、tag、`deploy/docker-compose*.yml`、`scripts/build-dist.ps1`、`scripts/check-docs.ps1`、docs/20/23/26/36/37 与 docs/48 §6。
