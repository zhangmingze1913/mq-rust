# R582 · M3.3：ConsumeQueue 段文件名改为字节偏移（RocketMQ 布局）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M3 第 2 项（G2）
> 结果：`ConsumeQueue` 新增字节偏移命名（`0, index×entries×20, …`），在 RocketMQ CommitLog 格式下由 broker 自动启用；旧“条目号”命名仍可读并**首次访问时迁移**；`--commitlog-format rocketmq` 现在同时对齐 CommitLog 与 CQ 的磁盘布局。测试 167 → 168。

---

## 1. 问题

审计事实：mq-rust 的 CQ 段文件名是 `index * segment_entries`（条目序号，如 `0, 300000, 600000`），RocketMQ 是**段起始字节偏移**（`0, 6000000, 12000000`，因为 300000×20B = 6,000,000）。文件名不同 → 目录无法互读、运维脚本/工具无法对齐。

## 2. 实现

### 2.1 `mq-store`（`ConsumeQueue`）

- 结构新增 `byte_offset_names: bool`。
- `cq_segment_path(base, index, segment_entries, byte_offsets)`：`byte_offsets=true` 时 `index × entries × 20`，否则沿用条目号。
- 新入口 `ConsumeQueue::open_with_segment_naming(path, segment_entries, byte_offset_names)`；`open_with_segment` 默认 false，保持兼容。
- 打开时**双命名探测**：
  - 先找目标命名文件；
  - 若不存在但另一种命名存在：`byte_offset_names=true` 时 `rename` 迁移到字节偏移名；`false` 时直接沿用旧文件（不迁移）。
  - 仍兼容 `<queue>.cq[.N]` 老布局的迁移。
- `segment_path()` 按当前模式生成新段文件名。

### 2.2 `mq-broker`

- `BrokerStore` 新增 `cq_byte_offset_names`：`--commitlog-format rocketmq` 时为 true，`mqrust` 时 false。
- 5 处 `ConsumeQueue::open_with_segment(...)` 改为 `open_with_segment_naming(..., self.cq_byte_offset_names)`，使 append/repair/冷读/压缩路径一致。

## 3. 测试（+1）

`consume_queue_byte_offset_names_match_rocketmq`：
- 4 条/段、写入 5 条 → 目录出现 `00000000000000000080`（4×20），且不存在 `…0004`；
- 用字节偏移模式重开读到 5 条；
- 用旧模式重开同样读到 5 条（双命名兼容）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 168 passed / 0 failed
```

## 4. M3 剩余

| 项 | 状态 |
|---|---|
| CommitLog 记录布局/预分配/`BLANK_MAGIC`/段对齐 ✅ | R580/R581 |
| CQ 段字节偏移命名 ✅ | 本轮 |
| IndexFile header 语义（`hashSlotCount` 已用槽、`indexCount` 从 1、`timeDiff` 秒） | R583 |
| 写入端 `BLANK_MAGIC`（已写区末尾） | R583（字节级细节） |
| 旧格式 → RocketMQ 格式迁移工具（CommitLog + CQ 一起） | R584 |
| 与 4.9.8 工具互读（离线 dump 对比） | R584（需 JDK/工具） |

## 5. 下一步

- R583：IndexFile header 字段语义对齐 + 写入端空白标记；随后 R584 迁移工具与互读验证。
