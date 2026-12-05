# R708 · `topicGetNums/topicGetSize` 真实统计

> 日期：2026-12-05
> 计划来源：[R707](../rounds/R707-topic-stats-202.md) 遗留项（get 统计仍为 0）
> 结果：PULL 时按 topic 累计拉取条数与字节，202 的 `TopicStatsTable` 现在同时返回真实 put/get 统计。测试 283 → 284。

---

## 1. 实现

- 新增 `GET_NUMS`/`GET_BYTES`（topic → u64，自启动累计）；
- PULL 分支在 `record_consumed` 后调用 `record_topic_get(topic, raw.len(), body 字节和)`；
- 202 `TopicStatsTable`：
  - `topicPutNums/topicPutSize` 来自 `store.topic_stats()`；
  - `topicGetNums/topicGetSize` 来自新增计数器。

## 2. 测试（+1）

`admin_topics.rs::topic_stats_table_reports_get_counts`：
1. 发送 2 条到 `stats202-get-topic`；
2. PULL 拉取（queue 0 offset 0，max 10）；
3. 请求 202 → `topicGetNums==2`、`topicGetSize>0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 284 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| get 计数 | 每次成功 PULL 返回的条数/字节（含重试/重复拉取） |
| 粒度 | 自启动累计（非分钟窗口） |
| lazy | 同样按 PULL 统计，与 put 的 CQ 累计口径一致 |

## 4. 下一步

- R709：继续审计剩余管理码（200 段/300 段），或做最终复核与收尾。
