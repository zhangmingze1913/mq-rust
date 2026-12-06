# R794 · `CLEAN_UNUSED_TOPIC(316)` 实现

> 日期：2026-12-06
> 计划来源：请求码覆盖复核（316 未实现）
> 结果：316 删除无消息且非系统的主题。测试 321 → 322。

---

## 1. 实现

`server.rs` 数值分支 `316`：

- 遍历 `store.topic_names()`；
- 跳过系统主题：`RMQ_SYS_*`、`%RETRY%*`、`TBW102`、`SCHEDULE_TOPIC_XXXX`；
- 所有队列 `max_offset <= min_offset`（无消息）→ `delete_topic`；
- remark：`removed N unused topic(s)`。

## 2. 测试（+1）

`admin_topics.rs::clean_unused_topic_removes_empty_topics`：
1. `17` 创建 `unused-316`（空）；
2. 向 `used-316` 发送 1 条；
3. `316` → SUCCESS；
4. `21` 的 `topicConfigTable` 不再含 `unused-316`，仍含 `used-316`。

过程中修正：17 的常量不存在（数值分支），测试改用 `17`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 322 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 系统主题 | 不删除 |
| 有消息的主题 | 不删除（即使只有历史消息） |
| 返回 | 删除数量 |

## 4. 下一步

- R795：终审归档到 322 项；或实现 213/327。
