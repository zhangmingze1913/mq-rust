# R702 · TraceView 读取接口（`/traces/view`）

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 建议 2（TraceView 专用读取接口）
> 结果：新增管理面 `GET /traces/view`，从 `RMQ_SYS_TRACE_TOPIC` 读取 4.9.8 trace 消息并按 topic/msgId/时间过滤返回 `TraceContext[]`；同时让 trace 模型对缺失字段宽容（serde default）。测试 279 → 280。

---

## 1. 实现

- `trace.rs`：`TraceBean`/`TraceContext` 增加 `serde(default)` + `Default`，4.9.8 客户端只带部分字段的 trace JSON 也可解析（此前缺字段会整条丢弃）；
- `admin.rs`：新增 `GET /traces/view`：
  - 参数：`topic`（业务 topic）、`msgId`、`from`、`to`（毫秒时间戳）、`limit`（默认 100，最大 1000）；
  - 从 store 的 `RMQ_SYS_TRACE_TOPIC` 各队列读取消息，解析为 `TraceContext`；
  - 按时间范围、topic、msgId 过滤 `traceBeans`，返回裁剪后的 `TraceContext[]`；
  - 非 GET → 400。

## 2. 测试（+1）

`trace_topic.rs::trace_view_lists_payloads_by_topic`：
1. 向 `RMQ_SYS_TRACE_TOPIC` 发送只含部分字段的 `TraceContext`（`traceBeans: [view-topic/view-msg-1]`）；
2. 轮询 `GET /traces/view?topic=view-topic`；
3. 断言返回包含 `view-msg-1` 且 `traceType=Pub`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 280 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 数据源 | trace topic 消息（与 4.9.8 一致） |
| 分页 | 仅 limit，无 offset（trace 查看场景足够） |
| 字段 | 返回原始 trace 上下文字段，不做补全 |
| lazy 模式 | `store.read` 走 CQ 按需读取，可用 |

## 4. 下一步

- R703：lazy 周期 checkpoint，或 G21–G23 的说明性收尾。
