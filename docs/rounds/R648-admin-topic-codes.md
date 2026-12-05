# R648 · 4.9.8 管理请求码 21/22/23/224（topic 配置与列表）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G16（管理请求码）
> 结果：补齐 4.9.8 的 `GET_ALL_TOPIC_CONFIG`(21)、`GET_TOPIC_CONFIG_LIST`(22)、`GET_TOPIC_NAME_LIST`(23)、`GET_TOPICS_BY_CLUSTER`(224)；修正 21 的错误响应体（原返回 `topicList`，4.9.8 期望 `topicConfigTable`）。测试 238 → 239。

---

## 1. 背景

R647 矩阵盘点 G16 时把 21/22/23 视为“已补”，实际只有 21 有一个占位实现，且返回体是 `{"topicList":[...],"brokerAddr":...}`——4.9.8 的 `GetAllTopicConfigResponseBody`/`TopicConfigSerializeWrapper` 期望 `{"topicConfigTable": {...}}`，mqadmin/运维工具会解析失败。22/23/224 完全没有实现。

## 2. 实现

`crates/mq-protocol/src/lib.rs` 新增常量：

```text
GET_ALL_TOPIC_CONFIG = 21
GET_TOPIC_CONFIG_LIST = 22
GET_TOPIC_NAME_LIST = 23
GET_TOPICS_BY_CLUSTER = 224
```

`crates/mq-broker/src/server.rs`：

- 新增 `topic_config_table(config, Option<&[String]>)`：按 store 的 topic 列表与队列数生成 4.9.8 `topicConfigTable`（`topicName/readQueueNums/writeQueueNums/perm/topicSysFlag/topicFilterType/order`）；
- 21 → 全量 `topicConfigTable`（替换原占位实现）；
- 22 → 读取扩展字段 `topicList`（逗号分隔）过滤；缺省返回全量；
- 23 / 224 → `{"topicList":[...]}`（broker 视角的 topic 名列表，224 在单 broker 场景等价）。

## 3. 测试（+1）

`crates/mq-broker/tests/admin_topics.rs`：启动 `--queues 3` 的 broker → 发一条消息自动建 topic → 断言：

- 23 与 224 的 `topicList` 含 `admin-topic`；
- 21 的 `topicConfigTable["admin-topic"].readQueueNums == 3`、`writeQueueNums == 3`；
- 22 带 `topicList=admin-topic` 时只返回该 topic。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 239 passed / 0 failed
```

## 4. 影响

- 4.9.8 的 topic 管理类工具（`mqadmin topicList/topicStatus`）现在能拿到正确结构；
- 21 的行为变化属于**修正**：此前返回的 `topicList` 字段并非 4.9.8 schema。

## 5. 遗留（G16 剩余）

| 请求码 | 名称 | 状态 |
|---|---|---|
| 303 | QUERY_CONSUME_TIME_SPAN | 未实现 |
| 307 | GET_CONSUMER_RUNNING_INFO | 未实现（需客户端配合） |
| 315 | VIEW_BROKER_STATS_DATA | 未实现 |
| 317 | GET_BROKER_CONSUME_STATS | 未实现 |
| 321 | QUERY_CONSUME_QUEUE | 未实现 |
| 328 | GET_ALL_PRODUCER_INFO | 未实现 |
| 329 | DELETE_EXPIRED_COMMITLOG | 未实现 |

## 6. 下一步

- R649：继续 G16 中可在 broker 侧独立完成的 303/315/317/321，或转 G2（4.9.8 存储迁移/互读工具）。
