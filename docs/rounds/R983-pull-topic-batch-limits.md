# R983 · 补齐 pull 主题校验与批量体积上限（356 项）

> 日期：2026-12-11
> 目标：继续对照 4.9.8 源码补齐 pull 路径校验。
> 结果：pull 未创建的主题返回 **TOPIC_NOT_EXIST**（对齐 PullMessageProcessor），
> 批量消息体 >4 MiB 返回 **MESSAGE_ILLEGAL**（对齐 checkMessages）；测试 354 → **356**。

---

## 1. pull 路径对齐

4.9.8 `PullMessageProcessor` 在读取前先 `selectTopicConfig`，主题不存在直接返回
`TOPIC_NOT_EXIST`（不会因 pull 自动建主题）；mq-rust 之前返回 `PULL_NOT_FOUND`。

实现：`BrokerStore::topic_exists()`，在 PULL_MESSAGE 分支解析请求后立即检查，
返回 `TOPIC_NOT_EXIST` + 与上游一致的 remark。

受影响测试：`config_file.rs` 与 `slave_role.rs` 的 slave 用例此前用未创建主题验证
slave 读语义（期望 19/20）；现在先通过 17 号命令创建主题，再验证 slave 分支，语义不变。
新增 `invalid_queue.rs::pull_unknown_topic_returns_topic_not_exist`。

## 2. 批量体积上限

4.9.8 `DefaultMessageStore.checkMessages` 对批量请求检查
`body.length > maxMessageSize`（默认 4 MiB → `MESSAGE_ILLEGAL`）；单发消息在 broker 侧
不做该检查（由客户端限制），本次保持一致：仅批量分支在解码前检查 4 MiB。

新增 `invalid_queue.rs::oversized_batch_body_is_rejected`（5 MiB body → MESSAGE_ILLEGAL）。

## 3. 验证

```text
cargo test --workspace → 356 passed
acceptance.sh quick → 全 PASS（TOTAL=356）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=356, round=R983)
```

## 4. 下一轮（R984）

1. 对齐 `PULL_OFFSET_MOVED` 的 `RMQ_SYS_OFFSET_MOVED_EVENT` 事件消息（上游会写系统主题）；
2. 对齐 CQ `tag_hash` 写入 tagsCode 的行为（若查询/console 依赖）；
3. 继续性能与业务复核。
