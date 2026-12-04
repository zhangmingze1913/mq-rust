# R583 · M3.3：IndexFile header 字段语义对齐 RocketMQ

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M3 第 2 项（G2）
> 结果：`IndexFile` header 的 `hashSlotCount` 改为**已用槽数**（原来是槽容量），条目 `timeDiff` 改为**秒**（原来是毫秒），`indexCount` 语义与 RocketMQ 一致（已写条目数；槽内位置本来就是 1 基，无需改）；打开旧文件时**自动迁移**（毫秒→秒、容量→已用槽）。测试 168 → 170。

---

## 1. 问题（复评证据）

审计指出 IndexFile 的 40B header 虽然长度/字段顺序与 RocketMQ 相同，但语义不同：

| 字段 | RocketMQ | 本轮之前 |
|---|---|---|
| `hashSlotCount`（offset 32） | 已使用的 hash slot 数 | 槽**容量**（5,000,000） |
| `timeDiff`（每条目 +12） | `(storeTime - beginTimestamp) / 1000`（秒） | 毫秒 |
| `indexCount`（offset 36） | 已写条目数 | 一致（N），槽值 1 基位置也与 RocketMQ 一致 |

后果：即使文件尺寸相同，RocketMQ 也无法正确解释（时间差放大 1000 倍、slot 计数错误）。

## 2. 实现（`crates/mq-store/src/index.rs`）

- `IndexFile` 新增 `used_slots` 字段；`write_index_header` 写入已用槽数。
- `put_entry`：
  - 插入到空槽（`next == 0`）时 `used_slots += 1`；
  - `timeDiff` 按 `((ts - begin) / 1000)` 存储（秒）。
- `get` / `entry_meta` / `query_by_time` 读取时 `begin_timestamp + diff * 1000`（秒 → 毫秒）。
- 打开时：
  - 统计 slot table 中非零槽位数；
  - 若 header 的槽字段 == 容量且实际已用 != 容量 → 判定为**旧布局**，把 `indexCount` 条目的 `timeDiff` 从毫秒改写为秒，并重写 header（已用槽 + 条目数），`flush` 落盘；
  - 槽字段 > 容量视为损坏。
- 新增 `used_slots()` 访问器（测试/观测用）。

**边界**：旧文件若所有槽恰好占满（已用 == 容量），会被当作新布局（时间差按秒解释）。这种文件只可能出现在极端哈希分布下，已在文档标注。

## 3. 测试（+2，另调整 4 个既有用例）

新增：
- `header_matches_rocketmq_field_semantics`：header[32..36] == `used_slots()` 且 ≠ 容量；header[36..40] == 3；第一条目 `timeDiff=0`、第二条 `=3`（秒）。
- `legacy_millisecond_index_is_migrated_on_open`：手工把 header 槽字段改回容量、把两条 diff 乘 1000，重开后 diff 变回秒（4s），条目数不变。

调整：既有时间范围用例改用真实毫秒时间戳（`1_700_000_000_000 + n*1000`），断言按秒精度——这是 RocketMQ 语义决定的（时间索引精度为秒）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 170 passed / 0 failed
```

## 4. M3 剩余

| 项 | 状态 |
|---|---|
| CommitLog 布局/预分配/段对齐/CQ 命名/IndexFile header ✅ | R580–R583 |
| IndexFile 目录与文件名（RocketMQ 为 `index/00000000000000000000`，当前 `indexfile`） | 待做（M3.4） |
| 写入端 `BLANK_MAGIC`（已写区末尾，字节级细节） | 待做（M3.4） |
| 旧格式 → RocketMQ 格式迁移工具（CommitLog + CQ + Index 一起） | M3.5 |
| 与 4.9.8 工具互读（离线 dump 对比） | M3.5（需 JDK/工具） |

## 5. 下一步

- R584：IndexFile 目录/文件名对齐 + 写入端空白标记 + 统一迁移工具入口（`mq-broker --migrate-store` 雏形）。
