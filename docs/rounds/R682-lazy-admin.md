# R682 · lazy 模式管理面语义：统计、retention、id 查询

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy 管理面补齐）
> 结果：lazy 下 `topic_stats` 用 CQ 逻辑长度统计（返回真实消息数）；retention 显式跳过并告警；`VIEW_MESSAGE_BY_ID` 返回 `SYSTEM_ERROR` 说明原因。测试 268 → 270。

---

## 1. 改动

| 能力 | lazy 行为 |
|---|---|
| `topic_stats` | 消息数 = `queue.len`（CQ 逻辑长度），不再因 `messages` 为空显示 0 |
| `retain(max_messages, max_bytes, max_age)` | **显式 no-op**（`Ok(0)` + `WARN`），因为 lazy 不载入消息体，无法按大小/年龄裁剪；返回 0 而非假装清理 |
| `VIEW_MESSAGE_BY_ID` | 返回 `SYSTEM_ERROR` + `"lazy startup: view message by id needs the id index"`（id 索引未加载） |
| `SEARCH_OFFSET_BY_TIMESTAMP` | R681 已保护：`SYSTEM_ERROR` |

## 2. 测试（+2）

`store_lazy.rs`：
1. `lazy_topic_stats_count_the_indexed_length`：写入 4 条 → lazy 打开 → `topic_stats()` 中该 topic 计数为 4；
2. `lazy_retention_is_explicitly_skipped`：写入 5 条 → lazy 打开 → `retain(1,0,0)` 返回 0（no-op），`max_offset=5`，仍可读出 5 条。

`lazy_broker.rs` 扩展：`VIEW_MESSAGE_BY_ID` → `SYSTEM_ERROR` 且 remark 含 `lazy startup`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 270 passed / 0 failed
```

## 3. 仍存差距

- retention 在 lazy 下完全不可用（需基于 CQ 段/commitlog 的裁剪实现）；
- `topic_stats` 的字节数在 lazy 下为 0（消息体未载入）；
- id 索引未加载，`VIEW_MESSAGE_BY_ID` 仅能报错；
- 以上均为 lazy 原型边界，默认（回放/快照）路径不受影响。

## 4. 下一步

- R683：按 CQ/commitlog 实现 lazy retention；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
