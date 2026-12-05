# R676 · 接收 `RMQ_SYS_TRACE_TOPIC` 的 4.9.8 trace 数据（G14 收尾）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G14（Trace）
> 结果：4.9.8 客户端写入 `RMQ_SYS_TRACE_TOPIC` 的 `TraceContext` JSON 会被解析，其 `traceBeans` 索引进 trace log，`/traces/4x` 可直接看到客户端打点。测试 265 → 266。

---

## 1. 4.9.8 打点方式

4.9.8 客户端把 trace 数据序列化为 `TraceContext` JSON，作为普通消息发送到系统 topic `RMQ_SYS_TRACE_TOPIC`。broker 只负责存储，trace 查看工具从该 topic 读取。

## 2. 实现

- `trace.rs`：
  - `pub const TRACE_TOPIC = "RMQ_SYS_TRACE_TOPIC"`；
  - `record_trace_payload(body)`：解析 `TraceContext`，按 `traceType` 映射事件（Pub→send、Sub→consume、Store→store、EndTransaction、Recall），为每个 `traceBean` 记录一条事件（topic/msgId/group）。
- `server.rs`：SEND_MESSAGE 成功后，若 `saved.topic == TRACE_TOPIC` 且 payload 可解析，则索引 beans（消息本身仍正常落盘，与 4.9.8 broker 行为一致）。
- `/traces/4x`（R669）因此能直接展示客户端 trace。

## 3. 测试（+1）

`crates/mq-broker/tests/trace_topic.rs::trace_topic_payloads_are_indexed`：
1. 启动 broker（remoting + admin）；
2. 发送 `SEND_MESSAGE` 到 `RMQ_SYS_TRACE_TOPIC`，body 为 `TraceContext{traceType:"Pub", groupName, traceBeans:[{topic:"biz-topic", msgId:"trace-msg-1", ...}]}`；
3. 轮询 `GET /traces/4x` 直到出现 `trace-msg-1`；
4. 断言 `traceType=Pub`、`biz-topic` 存在。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 266 passed / 0 failed
```

## 4. 仍存差距

| 项 | 说明 |
|---|---|
| 读取侧 | trace topic 的消息仍按普通消息存储；未实现 4.9.8 `TraceView` 专用读取接口 |
| 字段精度 | `offsetMsgId/tags/keys/bodyLength` 未回填 |
| 存储 | 未把 trace 数据单独归档/压缩 |

## 5. 下一步

- R677：索引化启动原型（R675 负面结论后的 P1），或 trace 读取接口。
