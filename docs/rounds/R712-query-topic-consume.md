# R712 · `QUERY_TOPIC_CONSUME_BY_WHO(300)` 语义化

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 未实现管理码（300）
> 结果：新增 `QUERY_TOPIC_CONSUME_BY_WHO(300)`：返回订阅了指定 topic 的消费组列表（JSON 数组），数据来自 heartbeat 注册的订阅关系。测试 286 → 287。

---

## 1. 实现

- `store.groups_subscribed_to(topic)`：读取订阅表 `(group, topic) → (sub, type)`，过滤 topic、去重排序；
- `server` 300 处理：`topic` 来自请求 ext/body，返回 JSON 数组（与 4.9.8 `Set<String>` 序列化一致）；
- 订阅关系由客户端 `HEART_BEAT` 的 `subscriptionDataSet` 写入（现有路径）。

## 2. 测试（+1）

`admin_topics.rs::query_topic_consume_by_who_lists_groups`：
1. `HEART_BEAT` 注册 `who-group`，订阅 `who-topic`；
2. 请求 `300`，`topic=who-topic`；
3. 断言返回数组包含 `who-group`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 287 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 数据来源 | 仅 heartbeat 注册的订阅（未 heartbeat 的客户端不出现） |
| 返回 | JSON 字符串数组，无分页 |
| 309 | `CONSUME_MESSAGE_DIRECTLY` 仍未实现（需要客户端侧语义） |

## 4. 下一步

- R713：309 或 221–223 的可行性评估；或最终复核与收尾。
