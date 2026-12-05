# R687 · lazy 模式时间戳偏移搜索（SEARCH_OFFSET_BY_TIMESTAMP）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy 时间索引）
> 结果：lazy 下按需构建 `(topic,queue) → [(position, timestamp)]` 时间索引（与 id 索引同一次 commitlog 解码 + CQ 映射），`SEARCH_OFFSET_BY_TIMESTAMP` 保护移除、命令可用。测试保持 273。

---

## 1. 实现

- 新增类型别名 `TimeIndex = HashMap<(String, i32), Vec<(i64, i64)>>` 与 `time_index` 字段；
- `ensure_lazy_id_index()` 扩展：
  - 解码 commitlog 时保留 `physical → (msg_id, store_timestamp)`；
  - CQ 遍历时在写入 id 索引的同时，把 `(position, timestamp)` 追加到 `time_index[(topic, queue)]`（CQ 顺序即位点顺序、时间戳单调）；
- `offset_by_timestamp` 的 lazy 分支：构建索引后线性查找首个 `stored_at >= timestamp_ms` 的 position；未命中返回 `base + len`（队尾）；
- `server.rs` 移除 `SEARCH_OFFSET_BY_TIMESTAMP if lazy_mode` 的 `SYSTEM_ERROR` 保护。

## 2. 测试（扩展）

`lazy_broker.rs`：
- `SEARCH_OFFSET_BY_TIMESTAMP(timestamp=0)` → `SUCCESS`，响应 ext `offset == "0"`（最早消息）；
- `VIEW_MESSAGE_BY_ID`（R686）与 `PULL_MESSAGE` 仍通过。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 273 passed / 0 failed
```

## 3. lazy 能力矩阵（更新）

| 能力 | lazy 下 |
|---|---|
| 拉取/消费、发送 | ✅ |
| `topic_stats` 计数 | ✅ |
| `retain(max_messages)` / `trim_commitlogs` | ✅ |
| `message_by_id` | ✅ 首次查询构建 id 索引 |
| `VIEW_MESSAGE_BY_ID` | ✅ R686 |
| **`SEARCH_OFFSET_BY_TIMESTAMP`** | ✅ 本轮（时间索引按需构建） |
| `max_bytes`/`max_age` retention | ⚠️ 忽略并告警 |

## 4. 注意

- 时间索引与 id 索引共享一次全量解码，首次查询成本 ≈ 一次回放；
- 线性查找（未二分）；大 topic 可改为二分；
- 索引常驻内存（每条消息 2 个 i64）。

## 5. 下一步

- R688：时间索引二分 + `max_bytes`/`max_age` lazy retention（解码时保留 body 长度/时间戳）；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
