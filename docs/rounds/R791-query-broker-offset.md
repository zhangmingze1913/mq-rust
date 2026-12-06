# R791 · `QUERY_BROKER_OFFSET(13)` 实现

> 日期：2026-12-06
> 计划来源：请求码覆盖复核（13 未实现）
> 结果：13 返回队列 max offset（与 30 GET_MAX_OFFSET 同值）。测试 318 → 319。

---

## 1. 实现

- `protocol`：`QUERY_BROKER_OFFSET = 13`；
- `server` 13：复用 `GetMaxOffsetRequest` 解析 `topic/queueId`，返回 ext `offset = store.max_offset(...)`。

## 2. 测试（+1）

`admin_topics.rs::query_broker_offset_matches_max`：
1. 发送 2 条；
2. 请求 13（topic/queueId=0）→ SUCCESS；
3. ext `offset == "2"`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 319 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 语义 | 队列当前最大位点 |
| 与 30 | 同值，13 为老客户端入口 |

## 4. 下一步

- R792：终审归档到 319 项；或继续请求码覆盖。
