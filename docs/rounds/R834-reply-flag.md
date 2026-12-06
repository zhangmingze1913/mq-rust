# R834 · 回复消息落盘开关提升为配置

> 日期：2026-12-06
> 计划来源：R833 的"落盘开关仍是环境变量"
> 结果：新增 `--store-reply-message` 与 `storeReplyMessageEnable` 配置项，去掉环境变量依赖；测试保持 331。

---

## 1. 实现

| 位置 | 改动 |
|---|---|
| `main.rs` Args | `--store-reply-message`（默认 false） |
| `BrokerProperties` | 读取 `storeReplyMessageEnable=true/1`，CLI 未开启时生效 |
| `BrokerConfig` | 新增 `store_reply_message: bool` |
| `server.rs` 324/325 | 用 `config.store_reply_message` 替代 `MQ_STORE_REPLY_MESSAGE` 环境变量 |
| 测试 | `reply_message.rs` 向 broker 传 `--store-reply-message` |

## 2. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 331 passed / 0 failed
```

- 回复推送成功后写入 reply topic 的断言仍通过（202 `topicPutNums >= 1`）；
- 默认关闭行为与 4.9.8 `storeReplyMessageEnable=false` 一致。

## 3. 与 4.9.8 的剩余差异

- 无（clientId 定向、5s 等待、失败码映射、落盘开关均已对齐；仅实现细节不同）。

## 4. 下一步

- R835：quick 验收，确认回复消息改动无回归；
- 之后可回到 F2（CQ/索引迁移）或 F3（K8s 多节点）。
