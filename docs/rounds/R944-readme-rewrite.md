# R944 · 按当前状态重写 README

> 日期：2026-12-08
> 目标：根据 mq-rust 的测试与开发情况重新书写 README
> 结果：README 从 1,125 行（以历史轮次表为主）重写为 **277 行 / 11 节**的现状文档；旧版“文档地图 + 逐轮记录”大表迁至 [docs/49-历史轮次索引](../49-历史轮次索引.md)，链接 1,341 个全部有效。

---

## 1. 旧版问题

1. 顶部状态行堆叠 R571–R938 的逐轮描述，读者难以获得当前状态；
2. “已知缺口”章节停留在 2026-12 早期复评（如“mq-client 空壳”“5.x 数据面 0/17”“Docker 不可用”），与 R943 的 `full`/`docker` 全绿、5.x SDK 冒烟通过矛盾；
3. 文档地图与轮次表混在一起（约 940 行），核心信息（架构、快速开始、配置、端点、测试、性能）被淹没；
4. 部分性能数字来自 debug 口径（R842 的“异步低 21–29%”）已被 R907 的 release 结果推翻，但旧 README 仍在引用。

## 2. 新 README 结构（11 节）

| 节 | 内容 |
|---|---|
| 顶部 | 版本、341 项测试、验收状态、协议、性能、仓库（均带证据链接） |
| 1 | 架构图（namesrv / broker / TC Raft） |
| 2 | 核心能力（协议、消息语义、存储、高可用、运维安全 5 张表，按现状标注 ✅/❌） |
| 3 | 快速开始（Docker Compose、Windows 原生脚本、Linux 手工命令、SDK 冒烟） |
| 4 | 配置（常用 CLI 参数 + 环境变量，源自 `mq-broker --help` 与代码） |
| 5 | 运维端点（`/version`、`/health`、`/stats`、`/raft/state`、`/metrics`、`/tx`、`/inbox`、`/fence` 等） |
| 6 | 测试与验收（fmt/clippy/341 测试、acceptance 三模式、压测脚本、bench-store、migrate-4x、netprobe） |
| 7 | 性能（release 表：异步/同步/消费/lazy/p999/同步刷盘，标注来源轮次） |
| 8 | 兼容性与已知限制（4.9.8 管理码、5.x 覆盖、K8s 多节点、长跑 SLO、lazy、`index/` 复用、0.9.0-rc.1） |
| 9 | 目录结构 |
| 10 | 文档（精选入口，完整历史见 docs/49） |
| 11 | 历史与边界（R1–R944 分期；不宣称生产就绪） |

## 3. 事实核对

| 事实 | 来源 |
|---|---|
| 版本 `0.9.0-rc.1`、10 个 crate 一致 | R939/R942、`Cargo.toml` |
| 341 passed / fmt / clippy 0 警告 | R943 gate、docs/36 §1 |
| quick/full/docker 全 PASS（含 migrate_100k、docker_raft） | R943 本轮实测 |
| 4.9.8 与 5.x SDK 冒烟 | docs/36 §2 |
| 异步 17,123 vs 15,049（R929）；同步 8,065 vs 5,056（R907）；R943 复测 14,145 vs 10,644 | docs/39 §45/§54、docs/42 §8–§9、本轮记录 |
| 消费 978 TPS、lazy 22ms、p999 与 flush 关系 | docs/42 §10–§12、docs/36 §9 |
| 未实现管理码 300/309/221–223；K8s 多节点未验证 | docs/36 §5–§6 |
| 5.x 17 + 16 方法覆盖 | docs/34 |
| 端点列表 | `crates/mq-broker/src/admin.rs` 路由 |

## 4. 验证

```text
docs consistency: OK (tests=341, round=R944, dist=False)
相对链接：1,341 个 → 缺失 0
README：277 行，11 个章节
```

代码未改动（仅 README 与 docs/49、索引类文档）。

## 5. 说明

- 旧版 README 的逐轮记录完整保留在 docs/49（946 行），未丢失历史；
- 未在 README 中断言 K8s 多节点、5 万 TPS、生产 1.0 等未达成项。
