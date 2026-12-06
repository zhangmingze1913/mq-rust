# R833 · 回复消息等价化：同步等待 + 可选落盘

> 日期：2026-12-06
> 计划来源：R832 的"部分实现"（fire-and-forget、无落盘）
> 结果：324/325 现在等待 326 客户端响应并支持 `MQ_STORE_REPLY_MESSAGE=1` 落盘；顺带修复 mq-tc 选举测试的时序抖动。测试保持 331。

---

## 1. 实现

| 项 | 内容 |
|---|---|
| 同步等待 | 324/325 生成独立 opaque，注册到 `pending_client_requests`，推送 326 后 `timeout(5s)` 等待客户端响应；SUCCESS → 管理端 SUCCESS，非 SUCCESS → SYSTEM_ERROR（含 code/remark），超时 → SYSTEM_ERROR |
| 可选落盘 | `MQ_STORE_REPLY_MESSAGE=1` 时，推送成功后把回复写入其 topic（`StoredMessage`），默认关闭（与 4.9.8 `storeReplyMessageEnable=false` 一致） |
| 测试 | `reply_message.rs` 增加"客户端返回失败码 → 管理端 SYSTEM_ERROR"与"202 主题统计 `topicPutNums>=1`"断言 |

## 2. 修复的测试抖动

`mq-raft`/`mq-tc` 的 `three_nodes_elect_and_replicate` 在高负载下偶发
`has to forward request to: None, None`（检查 leader 与写入之间选举迁移）。改为：
- 循环 40 次（100ms 间隔）取当前 leader 尝试 prepare/commit；
- 写入成功后再等待 20 次（50ms）确认 node a 的 committed 状态。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 331 passed / 0 failed
```

## 4. 与 4.9.8 的剩余差异

- 4.9.8 通过 producerManager 的 `senderId→channel`，我们使用 `by_client` 索引（等价）；
- 落盘开关使用环境变量而非 broker 配置项（后续可提升为 `--store-reply-message`）；
- 其余行为（超时 5s、错误措辞）已对齐。

## 5. 下一步

- R834：把 `MQ_STORE_REPLY_MESSAGE` 提升为 broker CLI 配置并补文档/测试；
- 或做一次 quick 验收确认回复消息改动无回归。
