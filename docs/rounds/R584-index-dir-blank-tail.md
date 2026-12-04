# R584 · M3.4：IndexFile 目录/文件名对齐 + 写入端 `BLANK_MAGIC`

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M3 第 2 项（G2 收尾）
> 结果：RocketMQ 格式下 IndexFile 落到 `index/00000000000000000000`（与 RocketMQ 目录/命名一致），旧 `indexfile` 自动迁移；CommitLog 每次 append/batch 后把已写区末尾写成 `BLANK_MAGIC`，与 RocketMQ 字节级一致。测试 170 → 172。

---

## 1. 实现

### 1.1 IndexFile 目录与文件名（`crates/mq-broker/src/store.rs`）

- `--commitlog-format rocketmq` 时 index 路径为 `<store>/index/00000000000000000000`；
- 若新路径不存在而旧 `<store>/indexfile` 存在 → 首次打开时 `rename` 迁移（目录自动创建）；
- 默认 `mqrust` 格式仍使用 `<store>/indexfile`，旧部署不变。

### 1.2 写入端空白标记（`crates/mq-store/src/lib.rs`）

- `append` 与 `append_batch` 写完记录后，若段内剩余空间 ≥4B，就在新写位置写 `BLANK_MAGIC`；
- 与 R581 的“段起点空白标记”配合，RocketMQ 读取器在已写区末尾即可停止（不依赖全零判断）；
- `scan`/`recover` 仍把 0 / `BLANK_MAGIC` 都视为结尾，兼容已有文件。

## 2. 测试（+2，另更新 1 个 mq-store 用例）

- `rocketmq_format_uses_index_directory`：RocketMQ 格式下 `index/00000000000000000000` 存在、`indexfile` 不存在、CQ 使用字节偏移命名。
- `rocketmq_format_migrates_legacy_index_file`：先用默认格式写入（生成 `indexfile`），再用 RocketMQ 格式打开 → 文件迁到 `index/`。
- `rocketmq_format_preallocates_and_rotates_segments` 增补断言：首段第 4000 字节（最后一条记录之后）= `BLANK_MAGIC`。

## 2.1 过程中发现并修复：元数据日志与 IndexFile 目录冲突

首版实现把 IndexFile 放到 `<root>/index/...`，而**元数据索引日志**（R128 的 msgId 索引 WAL）原本也放在 `<root>/index/`（CommitLog 目录布局）。两者指向同一文件 → IndexFile 把日志文件撑到 420MB、CommitLog 恢复时又截断 → 触发 **SIGBUS**（mmap 访问被截断的页）。

修复：元数据索引日志改到 `<root>/index_log`；打开时若发现旧 `<root>/index/000…` 的首 4 字节是 `MQR1`，自动把整个目录 `rename` 到 `index_log`（旧部署无感迁移）。已用单线程测试与全量测试验证不再出现 SIGBUS。

## 2.2 已知限制：切换 `--commitlog-format` 不等于迁移

`CommitLog::open_dir_with_format` 按**指定格式**解析记录：旧 MQR1 数据用 RocketMQ 格式打开会立即停止解析（首 4 字节是 `MQR1` 魔数），因此“已有数据直接换格式”不可行。R584 只保证 IndexFile/CQ 的**路径与命名**迁移；记录级转换需要 M3.5 的迁移工具（读旧写新、校验、回滚）。文档与测试都明确这一点。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 172 passed / 0 failed
```

## 3. M3 状态

| 项 | 状态 |
|---|---|
| CommitLog 记录布局 / 预分配 / 段对齐 / 空白标记 ✅ | R580/R581/R584 |
| CQ 段字节偏移命名 ✅ | R582 |
| IndexFile header 语义 ✅ / 目录与文件名 ✅ | R583/R584 |
| 统一迁移入口（CommitLog + CQ + Index 一次迁移、可回滚） | 待做（M3.5） |
| 与 4.9.8 工具互读（离线 dump 对比） | 待做（M3.5，需 JDK/工具） |
| broker `--commitlog-format` 默认切换评估 | 待做（需迁移工具 + 互读证据后） |

## 4. 下一步

- R585：M4 开始——Raft/TC 日志 `sync_all` + `IOFlushed` 真语义（G7，掉电 RPO）；随后 G8 快照追赶。
- M3 的迁移工具与互读验证排在 M4 之后（依赖 JDK/容器环境）。
