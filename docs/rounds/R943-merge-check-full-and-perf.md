# R943 · 分支合并核查 + full 验收 + 性能校验

> 日期：2026-12-08
> 目标：合并 GitHub 全部分支到 main，跑全面测试与性能校验，并推送
> 结果：远端 **只有 main 一个分支**（无开放 PR，`v0.9.0-rc.1` 为 main 祖先）→ 合并范围为空；`acceptance.sh full` 全绿（含 migrate_100k）；release 性能复测完成，异步对 RocketMQ 仍 **+32.9%**。

---

## 1. 分支核查（合并部分）

| 检查 | 结果 |
|---|---|
| 远端分支（GitHub API） | 仅 `main`（`6a4708e`），无其它分支 |
| 开放 PR | 0 |
| 本地分支 | `main` 与 `origin/main`，无游离分支 |
| tag `v0.9.0-rc.1` | 是 `main` 的祖先（`git merge-base --is-ancestor` 通过） |
| 本地 vs 远端 | 一致（`6a4708e`），工作区 clean |

结论：**没有需要合并的分支**；"合并所有分支到 main"已天然满足，无需产生 merge commit。

## 2. 全面测试（`scripts/acceptance.sh full`）

```text
gate          PASS
gate_docs     SKIP（按脚本约定）
sdk4          PASS
sdk5          PASS
sdk_lazy      PASS
admin_smoke   PASS
migrate_100k  PASS
ACCEPTANCE_OK mode=full   FULL_EXIT=0
```

## 3. Docker 验收（`scripts/acceptance.sh docker`）

```text
gate          PASS
sdk4          PASS
sdk5          PASS
sdk_lazy      PASS
admin_smoke   PASS
migrate_100k  PASS
docker_raft   PASS
ACCEPTANCE_OK mode=docker   DOCKER_EXIT=0
```

## 4. 性能校验（release，WSL，4 线程 20k）

| 场景 | 本次 | 历史基线 | 说明 |
|---|---|---|---|
| 异步发送 | **12,099 / 13,184 TPS** | 18,622（R908）/17,123（R929） | 本次宿主负载更高（同批 RocketMQ 也降至 9.8–11.5k） |
| 同步发送 | **7,905 TPS**（p50 301µs，p99 2,413µs） | 9,268（R907） | 同上 |
| 消费 | **978 TPS** | 983 | 基本一致 |
| lazy 启动 | **3 ms** | <1ms 级 | 测量分辨率 10ms，属正常 |

### 同批对照（异步，2 对交替）

| 对 | mq-rust | RocketMQ 4.9.8 |
|---|---|---|
| 1 | 14,025 | 11,488 |
| 2 | 14,265 | 9,799 |
| 中位 | **14,145** | 10,644 |

**+32.9%，2/2 对占优**：与 R929（+13.8%）、R907（+42.4%）方向一致；绝对值随宿主波动，但相对优势稳定。

## 5. 推送

- 文档与记录提交后推送到 `main`（`push-via-api.mjs`，API 镜像提交）；
- 远端/本地 SHA 一致性在收尾时校验。

## 6. 边界

- 性能数字为单机 WSL 回环、4 连接、release；宿主负载显著影响绝对值，只能同批比较；
- Docker 模式本轮已重跑并通过（docker_raft PASS），无需再补。
