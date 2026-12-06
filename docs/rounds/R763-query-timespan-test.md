# R763 · `QUERY_CONSUME_TIME_SPAN(303)` 覆盖测试

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（303 早已实现，但缺少测试）
> 结果：新增 `query_consume_time_span_reports_queue_times`，验证 303 的每队列 min/max/consume 时间与 delayTime。测试 309 → 310。

---

## 1. 说明

`server.rs` 的 303 实现已存在（同 4.9.8 语义）：

- 主题不存在 → `TOPIC_NOT_EXIST`；
- 每队列返回 `minTimeStamp`（最早存储时间）、`maxTimeStamp`（maxOffset-1 的消息时间）、`consumeTimeStamp`（消费位点-1 的时间或最早时间）、`delayTime`（位点落后时 now-next 时间）。

本轮**不修改实现**，只补测试覆盖（此前 303 没有专门用例）。

## 2. 测试（+1）

`admin_topics.rs::query_consume_time_span_reports_queue_times`：
1. 发送 2 条到 `span-topic`；
2. 15 提交位点 1；
3. 请求 303（topic/group）→ SUCCESS；
4. 断言 `consumeTimeSpanSet[0].messageQueue.queueId==0`、`maxTimeStamp>0`、`consumeTimeStamp>0`、`delayTime>=0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 310 passed / 0 failed
```

## 3. 下一步

- R764：终审归档到 310 项；或继续为已实现管理码补测试（如 322/45）。
