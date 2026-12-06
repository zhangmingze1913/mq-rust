# R772 · `RESUME_CHECK_HALF_MESSAGE(323)` 实现

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（323 未实现）
> 结果：323 将指定半消息的检查计数清零并重新置为待检查；找不到/已结束则报错。测试 314 → 315。

---

## 1. 实现

- `protocol`：`RESUME_CHECK_HALF_MESSAGE = 323`；
- `store.rs`：`resume_half(msg_id) -> bool`：命中半消息条目时 `check_count=0`、`last_check_ms=0`、`created_at_ms=now`；
- `server.rs` 323：
  - 缺 `msgId` → `SYSTEM_ERROR`；
  - `resume_half` 成功 → SUCCESS + remark `scheduled for re-check`；
  - 未找到 → `SYSTEM_ERROR` + `not found or already settled`。

## 2. 测试（+1）

`half_resume.rs::resume_half_resets_check_count`：
1. `prepare_half` 写入半消息；
2. `mark_checked` 后 `pending_half` 的 check_count=1；
3. `resume_half` → true，check_count 归零；
4. 未知 id → false。

（首版测试误用 `mq_broker::store::StoredMessage`（私有 re-export），改为 `mq_protocol::message::StoredMessage`。）

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 315 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 语义 | 重置检查计数，让事务检查器重新回查 |
| 已结束 | 不在半消息表中，返回错误 |
| 持久化 | 半消息事件日志已有记录；计数清零不单独落盘（重启后由事件重建） |

## 4. 下一步

- R773：终审归档到 315 项；或继续 324/325 回复消息等管理码。
