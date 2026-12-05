# R688 · lazy bytes/age retention + 时间索引二分

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy bytes/age retention）
> 结果：lazy retention 现在同时支持 `max_messages`、`max_bytes`、`max_age_ms`（时间索引携带 body 长度与时间戳）；`offset_by_timestamp` 改为二分查找。测试 273 → 275。

---

## 1. 实现

- `TimeIndex` 由 `(position, timestamp)` 扩展为 `(position, timestamp, body_len)`；
- 索引构建（`ensure_lazy_id_index`）：
  - commitlog 解码保留 `physical → (msg_id, store_timestamp, body_len)`；
  - CQ 遍历时把 `(position, timestamp, body_len)` 写入 `time_index`；
- lazy `retain`：
  - `max_messages`：原有按 CQ 头裁剪；
  - `max_bytes`：按索引累计 body 长度，超出则从队头丢弃；
  - `max_age_ms`：`cutoff = now - max_age`，`partition_point` 找到首个不早于 cutoff 的位置，丢弃之前所有；
  - 三者取最大丢弃数，走同一 `drop_cq_prefix`；
  - 若未构建索引且需要 bytes/age，先构建一次；
- `offset_by_timestamp` lazy 分支改为 `partition_point` 二分（时间戳单调）。

## 2. 测试（+2）

`store_lazy.rs`：
1. `lazy_retention_honours_bytes_and_age`：5 条 × 11B body → `retain(0, 25, 0)` 丢弃 3，`max_offset=5`，`read` 从 3 开始返回 2 条；
2. `lazy_retention_drops_messages_older_than_the_age_limit`：3 条 `store_timestamp = now-120s` + 2 条新消息 → `retain(0, 0, 30_000)` 丢弃 3，剩 2 条。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 275 passed / 0 failed
```

## 3. lazy 能力矩阵（最终）

| 能力 | lazy 下 |
|---|---|
| 拉取/消费、发送 | ✅ |
| `topic_stats` 计数 | ✅ |
| `retain(max_messages/max_bytes/max_age)` | ✅ |
| `trim_commitlogs` | ✅（CQ 头驱动） |
| `message_by_id` / `VIEW_MESSAGE_BY_ID` | ✅ |
| `SEARCH_OFFSET_BY_TIMESTAMP` | ✅（二分） |
| 启动耗时（1M） | 22ms（R680） |

## 4. 注意

- bytes/age retention 依赖一次性全量索引构建（≈一次回放），之后复用；
- 索引常驻内存（每条消息 3 个 i64 + 元数据）；
- `topic_stats` 的字节数在 lazy 下仍为 0（索引未汇总到统计）。

## 5. 下一步

- R689：lazy `topic_stats` 字节数（由索引汇总）；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
