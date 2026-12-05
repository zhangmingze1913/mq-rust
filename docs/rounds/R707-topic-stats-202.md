# R707 · `GET_TOPIC_STATS_INFO(202)` 保真：TopicStatsTable

> 日期：2026-12-05
> 计划来源：[R706](../rounds/R706-mgmt-codes.md) 遗留项（202 返回 offsetTable 而非 put/get 统计）
> 结果：202 改为返回 4.9.8 `TopicStatsTable` 形状：`{topic: {topicPutNums, topicPutSize, topicGetNums, topicGetSize}}`，put 计数/字节来自 store 实际数据。测试 282 → 283。

---

## 1. 变更

`server.rs` 的数字分支 `202 =>`：

- 旧：返回 `{"offsetTable": {...}}`（语义不符）；
- 新：
  ```json
  {
    "topicStatsTable": {
      "<topic>": {
        "topicPutNums": <消息数>,
        "topicPutSize": <body 字节>,
        "topicGetNums": 0,
        "topicGetSize": 0
      }
    }
  }
  ```
- put 数据来自 `store.topic_stats()`（lazy 模式为 CQ 逻辑长度/索引字节）。

## 2. 测试（+1）

`admin_topics.rs::topic_stats_table_reports_put_counts`：
1. 向 `stats202-topic` 发送 2 条消息；
2. 请求 `202`；
3. 断言 `topicStatsTable["stats202-topic"]` 的 `topicPutNums==2`、`topicPutSize>0`、`topicGetNums==0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 283 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| get 统计 | 仍为 0（未按 topic 统计拉取字节） |
| 粒度 | 自启动累计（非分钟窗口） |
| lazy | put 计数用 CQ 长度 |

## 4. 下一步

- R708：`topicGetNums/Size` 的真实统计（按 topic 记录拉取），或继续审计剩余管理码。
