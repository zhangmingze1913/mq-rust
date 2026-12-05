# R714 · `CONSUME_MESSAGE_DIRECTLY(309)` 真代理

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 未实现管理码（309）
> 结果：新增 309 代理：broker 将请求转发给目标消费组连接，按 opaque 关联响应并在 5s 内回传；与 307 共用新的 `forward_to_consumer` helper。测试 288 → 289。

---

## 1. 实现

- `protocol`：新增 `CONSUME_MESSAGE_DIRECTLY = 309`；
- `server`：
  - 抽出 `forward_to_consumer(config, group, client_id, code, opaque, cmd)`：
    - 分配新 opaque、注册 oneshot、复制 ext/body；
    - `send_to(group, clientId)` 优先，回退 `send(group)`；
    - 5s 超时 → `SYSTEM_ERROR`（"did not answer request code ..."）；无连接 → `CONSUMER_NOT_ONLINE`；
  - 309 处理：组为空/不在线 → `CONSUMER_NOT_ONLINE`，否则调用 helper 转发；
  - 307 保持原实现不变（后续可切到 helper）。

## 2. 测试（+1）

`consumer_running_proxy.rs::consume_message_directly_is_proxied`：
1. 消费者 heartbeat 注册 `direct-group/direct-cid`；
2. 请求方发 309（含 consumerGroup/clientId）；
3. 消费者收到 309 并回复 `direct-result`；
4. 请求方收到 `SUCCESS` + `direct-result`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 289 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 客户端语义 | broker 只代理，实际消费由消费者执行 |
| 超时 | 5s，超时返回 SYSTEM_ERROR |
| clientId | 优先精确匹配，未知时回退组内任一连接 |

## 4. 下一步

- R715：221–223 可行性结论，或最终复核（docs/36 至 289 项）。
