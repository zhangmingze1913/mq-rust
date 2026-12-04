# R571 · 重评估：环境恢复、四份代码审计、P0 修复与实施计划

> 日期：2026-12-04
> 基线：`b1427ce`（`docs: mark p1 as environment bound`）
> 结果：恢复本机测试环境（WSL2 + Rust 1.100.1），完成存储/协议/语义/HA 四份只读审计，修复 3 个 P0 级缺陷，产出 [33-对标复评与实施计划](../33-对标复评与实施计划.md)。测试 140 → 144，全绿。

---

## 1. 环境：从“无法验证”恢复到“可跑全量测试”

本轮开始时宿主状态与上一轮完全不同：

| 项 | 发现 | 处理 |
|---|---|---|
| Rust 工具链 | 宿主无 `cargo`/`rustc`/`rustup`，仓库也没有 `target/` | 在 WSL 新建 Ubuntu 24.04.5，安装 build-essential/cmake/perl + rustup（rustc 1.100.1 + rustfmt + clippy） |
| WSL | 只有 kiri 的损坏发行版（`WSL_E_DISTRO_NOT_FOUND`），无可用发行版 | 用 Ubuntu base rootfs 导入 `F:\wsl\Ubuntu`（8 vCPU / 7 GB） |
| Docker | `docker version` 报 `Kiri's setup isn't finished`；`%LOCALAPPDATA%\Kiri\setup.json` 为 `done:false` | 未修复（需 GUI/管理员交互）。容器验收顺延到 M4/M7 |
| Git | `git` 不在 PATH，实际在 `D:\soft\git\cmd` | 显式加入 PATH；push 凭据可用 |
| GitHub 连通性 | `github.com:443` 的 DNS 被污染（解析到 `57.155.223.240` 等不可达地址），HTTPS 间歇 `Connection reset` | 在 `C:\Windows\System32\drivers\etc\hosts` 固定 `140.82.114.4 github.com`（已备份 `hosts.bak-dsh`）；`api.github.com`/`raw.githubusercontent.com` 正常 |
| GitHub 凭据 | Credential Manager 为空，`git push` 触发 GCM 浏览器 OAuth | 用户在浏览器完成授权后 GCM 存入 `git:https://github.com`（账户 `zhangjunfang`）；本轮 3 个提交已推送（`b1427ce..5923db7`） |

测试执行方式：Windows 是源，`tar` 同步到 WSL 的 `/root/mq-rust`（ext4），在 Linux 跑 `cargo fmt/clippy/test`，结果回写文档。首次全量编译 5m11s（含 aws-lc-sys）。

复现步骤见 `scripts/wsl-verify.sh`（同步 + fmt + clippy + test）。

---

## 2. 四份审计（只读、逐条 `path:line`）

| 审计 | 文档 | Top 结论 |
|---|---|---|
| 存储 | [audit-2026-12-store](../research/audit-2026-12-store.md) | 数字贴近（420,000,040B IndexFile、20B CQ 条目、300k/段），但文件语义不同：CommitLog 多 12B `MQR1` 头、不预分配、无 `BLANK_MAGIC`；无 Reput；CQ/Index 不 fsync；无 checkpoint/abort |
| 协议 | [audit-2026-12-protocol](../research/audit-2026-12-protocol.md) | 线格式与 4.9.8 逐字段一致；95 个 RequestCode 仅 37 个有入口（38.9%）；`mq-client` 是空壳；5.x gRPC 0/17 |
| 语义 | [audit-2026-12-features](../research/audit-2026-12-features.md) | 位点未命中返回 0（应 22）、重试无退避阶梯、`LOCK_BATCH_MQ` 假锁、延时未用 `SCHEDULE_TOPIC_XXXX`、Trace 结构非 `TraceBean` |
| HA/部署 | [audit-2026-12-ha](../research/audit-2026-12-ha.md) | NameServer 无动态注册；Raft/TC 日志不 fsync；`full_snapshot` 返回 `Unreachable`、TC `unimplemented!()`；部署清单没有接线任何 HA 参数 |

审计同时纠正了大量文档偏差（README 说“TLS/gRPC 未完成”，实际已实现；`docs/03` 说“顺序消息 ✅/退避重试 ✅”与实际不符等），偏差清单在各审计 §4。

---

## 3. 本轮代码修复（P0）

| # | 问题 | 修复 | 证据 |
|---|---|---|---|
| 1 | `SEARCH_OFFSET_BY_TIMESTAMP` 常量写成 32（4.9.8 应为 29），且缺 `GET_EARLIEST_MSG_STORETIME(32)`、`VIEW_MESSAGE_BY_ID(33)`、`QUERY_NOT_FOUND(22)` 等 | 修正常量并补 9 个响应码；新增 4.9.8 常量对照测试 | `mq-protocol/src/lib.rs` |
| 2 | `QUERY_CONSUMER_OFFSET` 未命中返回 `SUCCESS + offset=0` → 新消费组全量重放 | 新增 `try_query_offset`，未提交返回 `QUERY_NOT_FOUND(22)`（客户端据此走 LAST/FIRST 策略） | `mq-broker/src/server.rs`、`store.rs` |
| 3 | 批量写路径 `physical_offset` 恒为 0 落盘（Raft 批处理），重启后物理索引塌缩、trim 判定失效 | `append_msgs_batch` 与无 writer 分支按“当前日志长度 + 前序记录长度”预测偏移，新增 `StoredMessage::encode_at` 在编码后打戳；`mq-store` 暴露 `RECORD_HEADER_LEN` | `mq-protocol/src/message.rs`、`mq-store/src/lib.rs`、`mq-broker/src/store.rs` |

新增测试 4 个：

- `codes_match_rocketmq_4_9_8`（协议常量表）
- `encode_at_stamps_physical_offset_without_changing_size`
- `uncommitted_offset_is_distinguishable_from_zero`
- `batch_append_persists_physical_offsets`（批量写 → 重开 → 偏移一致）

---

## 4. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / 8 vCPU
cargo fmt --all -- --check     → 通过
cargo clippy --workspace --all-targets -- -D warnings → 通过（0 warning）
cargo test --workspace         → 144 passed, 0 failed（基线 140）
```

**未验证**：Java 4.9.8/5.3.4 SDK 兼容矩阵（宿主无 JDK）；Docker/K8s（Kiri 未完成 setup）。这两项都写入了计划的验收门槛，不当作已完成。

---

## 5. 结论与下一步

- 项目当前定位：**4.9.8 Remoting 子集兼容 + 自研存储/HA/事务**，不是 RocketMQ 1:1 实现；5.x 数据面为零。
- 计划：[33-对标复评与实施计划](../33-对标复评与实施计划.md) 定义 G1–G23 与 M1–M7。
- 下一轮（R572）从 **M1 首项**开始：刷盘语义（`--flush-disk-type sync|async`、组提交、`FLUSH_DISK_TIMEOUT`、CQ/Index fsync），并用 kill -9 用例验证“sync 模式已 ACK 不丢”。
