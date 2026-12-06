# R832 · F1：回复消息链路（324/325 → 326 定向推送）

> 日期：2026-12-06
> 计划来源：docs/40 F1；解除 R779 的"不实现"结论
> 结果：producer clientId 索引 + 324/325 校验 + 326 定向推送；测试 329 → 331。

---

## 1. 实现

| 位置 | 改动 |
|---|---|
| `connections.rs` | `ProducerConnections` 增加 `by_client` 索引与 `register_client`/`send_to_client`/`remove_client` |
| `server.rs` 心跳 | producer 注册时同时登记 clientId |
| `server.rs` 35 | `UNREGISTER_CLIENT` 清理 clientId 索引 |
| `server.rs` 324/325 | 解析 `properties` 中的 `REPLY_TO_CLIENT`，构建 326 并推送到对应 producer；缺失/未知 client 返回 `SYSTEM_ERROR` |
| 测试 | `reply_message.rs`（成功推送、缺失属性、未知 client） |

语义说明（与 4.9.8 的差异）：

- 4.9.8 推送 326 后**同步等待**客户端响应，并在 `storeReplyMessageEnable` 时落盘；
- 本实现为**fire-and-forget**（推送成功即返回），落盘交给调用方 reply topic；
- 差异已写入 docs/36 与 docs/40，属"部分实现"而非完整等价。

## 2. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 331 passed / 0 failed
```

新增测试：
- `connections::tests::registers_and_sends_by_client_id`
- `reply_message::send_reply_pushes_to_the_requesting_producer`

## 3. 测试内容

1. producer 心跳注册 `reply-producer/cid-324`；
2. 管理端 324（properties 含 `REPLY_TO_CLIENT`）→ producer 收到 326（body 一致），管理端 `SUCCESS`；
3. 缺 `REPLY_TO_CLIENT` → `SYSTEM_ERROR`；
4. 未知 client → `SYSTEM_ERROR`。

## 4. 后续

- R833：补"同步等待 326 响应"与 `storeReplyMessageEnable` 落盘，做成与 4.9.8 等价；
- 或用 Java 客户端做一次端到端 request/reply 验证后再收口。
