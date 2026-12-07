# R887 · 本轮目标收尾验证

> 日期：2026-12-07
> 目的：对照当前目标逐项收集证据（功能/性能对标、规划、测试、文档、GitHub 同步），并给出最终状态。

---

## 1. 目标逐项证据

| 目标项 | 证据 |
|---|---|
| 与 apache/rocketmq 功能对标 | docs/36 §10 功能对标总表（15 个面：Remoting/事务/延时/批量/324–326/管理码/gRPC/存储迁移/直读/HA/容器/可观测性）；docs/40 缺口表与 F1–F5 规划；SDK4/SDK5/lazy SDK 冒烟持续通过 |
| 与 RocketMQ 性能对标 | docs/39 §0–§30：同步 6.4k vs 7.0k（p99 更优）、消费 ~1%、异步 21–29%（锁竞争，4 条负结果）、p999 归因 append 停顿、flush/同步刷盘/分片对照 |
| 功能实施规划与步骤 | docs/40（F1 回复消息已完成、F2 存储直读已完成、F3 K8s 环境受限、F4 负结果、F5 待裸机）；docs/33 逐轮表 |
| 细性能测试规划与步骤 | docs/38（方法/场景/命令/调优指引 §8）；`tools/mq-bench` + `scripts/bench-*` 可复现 |
| 尽量在现有环境测试 | WSL 单机 + Docker 3 节点 + k3s 单节点（多节点受镜像网络限制）；同批次对照、5 次重复、慢请求分段、flush/刷盘/分片实验 |
| 每步执行测试 | 每轮 cargo fmt/clippy/test + 按需 quick/full/docker；最新 full（04:19:51Z–04:24:07Z）`GATE_RETRY=0`、`TOTAL=333` |
| 文档同步 | docs/20/33/36/37/38/39/40 + rounds/R887 847 份；check-docs `tests=333, round=R887` |
| 提交 GitHub | local == remote（见 §3），每轮独立提交（feat/fix/perf/docs/test） |

## 2. 测试与验收基线

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh full → ACCEPTANCE_OK（gate/sdk4/sdk5/sdk_lazy/admin_smoke/migrate_100k）
acceptance.sh docker → 第 18 次全绿（R886，含故障切换）
```

## 3. 仓库状态

```text
main = 本提交（R887）
remote main == local HEAD（每次提交后经 GitHub API 校验）
工作区 clean
```

## 4. 明确边界（详见 docs/40 L1–L9）

- K8s 多节点：环境受限（无节点/系统镜像）；
- 异步 SEND 21–29%：锁竞争，需专门设计（无锁 CQ/批量提交/异步写回）；
- p999：flush 间隔为主因，默认 1000ms 不变；
- `index/` 复用：评估后不做；
- 零丢失：同步刷盘 116–235 TPS，需接受吞吐代价。

## 5. 结论

当前目标（功能/性能对标、规划、测试、文档、GitHub 同步）已形成闭环；后续如继续，应另立专门设计（异步锁竞争重构、裸机性能复核、K8s 多节点环境）。
