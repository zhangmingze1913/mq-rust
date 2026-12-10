# R984 · PULL_OFFSET_MOVED 写入系统事件（357 项）

> 日期：2026-12-11
> 目标：对齐 4.9.8 的 offset 校正审计消息。
> 结果：pull 偏移越界返回 `PULL_OFFSET_MOVED` 时写入
> `RMQ_SYS_OFFSET_MOVED_EVENT`（JSON 事件 + KEYS/TAGS=消费组）；测试 356 → **357**。

---

## 1. 上游行为

`PullMessageProcessor` 在 `PULL_OFFSET_MOVED` 分支调用 `generateOffsetMovedEvent`：
向 `RMQ_SYS_OFFSET_MOVED_EVENT` 写入 `OffsetMovedEvent`（consumerGroup、messageQueue、
offsetRequest、offsetNew），tags/keys 均为消费组，便于运维审计 offset 重置。

mq-rust 之前只返回 `PULL_OFFSET_MOVED`，没有审计消息。

## 2. 实现

- 新增 `record_offset_moved_event()`（`server.rs`）：构造 StoredMessage，body 为
  `serde_json` 事件，properties 为 `KEYS\u{1}<group>\u{2}TAGS\u{1}<group>\u{2}`，
  queue 0，`store.append()` 写入（store 自动创建该系统主题）；
- 仅主节点记录（`!config.broker_is_slave`），与上游"slave 且未开启 offsetCheckInSlave 不记录"一致；
- 写入失败仅告警，不影响 pull 响应。

## 3. 测试

`invalid_queue.rs::offset_moved_records_system_event_message`：
发送 1 条消息后以 offset 5 拉取 → 收到 `PULL_OFFSET_MOVED`；
随后从 `RMQ_SYS_OFFSET_MOVED_EVENT` queue 0 拉取 → `SUCCESS`，响应体包含
`offset-event-group`（lossy 解析二进制消息体中的 JSON）。

## 4. 验证

```text
cargo test --workspace → 357 passed
acceptance.sh quick → 全 PASS（TOTAL=357）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=357, round=R984)
```

## 5. 下一轮（R985）

1. CQ `tag_hash` 写入 tagsCode（Java hashCode 兼容）并评估查询/console 影响；
2. 对比 `ConsumerManageProcessor`（offset 查询/更新、consumer 状态）差异；
3. 性能复核与全量回归。
