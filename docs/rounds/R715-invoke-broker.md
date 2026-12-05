# R715 · `INVOKE_BROKER_TO_RESET_OFFSET(222)` 与 `GET_CONSUMER_STATUS(223)`

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 未实现管理码（221–223）
> 结果：222 在 broker 侧重置消费位点；223 通过 `forward_to_consumer` 代理给消费客户端。测试 289 → 291。

---

## 1. 实现

- `protocol`：新增 221/222/223 常量；
- 222 `INVOKE_BROKER_TO_RESET_OFFSET`：
  - 参数 `consumerGroup/topic/queueId/commitOffset`；
  - 缺参 → `SYSTEM_ERROR`；成功 → `store.update_offset(...)` + remark `offset ... reset to N`；
- 223 `INVOKE_BROKER_TO_GET_CONSUMER_STATUS`：
  - 组不在线 → `CONSUMER_NOT_ONLINE`；
  - 在线 → `forward_to_consumer(...)` 转发给客户端（clientId 优先、组内回退、5s 超时）；
- 221 为 broker→client 方向，broker 不处理。

## 2. 测试（+2）

- `admin_topics.rs::invoke_broker_to_reset_offset`：222 重置 `reset-group/reset-topic@0=4`，`GET_ALL_CONSUMER_OFFSET(43)` 验证为 4；
- `consumer_running_proxy.rs::invoke_broker_to_get_consumer_status_is_proxied`：消费者 heartbeat 后，223 被转发并回传 `status-body`。

另：修复 `admin_topics` 测试辅助函数在重试时目录被删导致的偶发 "No such file or directory"（每次重试 `create_dir_all`）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 291 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 222 | broker 侧直接改位点，不广播给客户端 |
| 223 | 真代理，语义同 307 |
| 221 | 不处理（broker 发起） |

## 4. 下一步

- R716：最终收尾复核（docs/36 至 291 项、确认无回归），或对剩余 G 清单做一次结论性归档。
