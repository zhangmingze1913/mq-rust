# R761 · PULL_MESSAGE 携带 commitOffset 时提交位点

> 日期：2026-12-06
> 计划来源：4.9.8 拉取语义（`PullMessageProcessor` 在 commitOffset > 0 时为集群消费提交位点）
> 结果：PULL 请求中的 `commitOffset` 现在会写入消费位点（广播消费仍本地维护）。测试 308 → 309。

---

## 1. 变更

`server.rs` 的 PULL 处理，在解析 `PullMessageRequest` 后：

```rust
if req.commit_offset > 0
    && !req.consumer_group.is_empty()
    && !config.store.is_broadcast_consumer(&req.consumer_group)
{
    config.store.update_offset(&req.consumer_group, &req.topic, req.queue_id, req.commit_offset);
}
```

与 15 `UPDATE_CONSUMER_OFFSET` 的广播判断一致。

## 2. 测试（+1）

`admin_topics.rs::pull_commit_offset_updates_consumer_offset`：
1. 发送 2 条；
2. PULL `maxMsgNums=1, commitOffset=2` → SUCCESS；
3. `QUERY_CONSUMER_OFFSET(14)` → `offset == "2"`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 309 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 广播消费 | 不提交（沿用本地位点） |
| commitOffset=0 | 不提交（避免误把 0 当有效位点） |
| 生效时机 | 拉取请求处理开始时 |

## 4. 下一步

- R762：终审归档到 309 项；或继续拉取/消费语义边界。
