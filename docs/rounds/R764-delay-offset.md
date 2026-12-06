# R764 · `GET_ALL_DELAY_OFFSET(45)` 实现

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（45 未实现）
> 结果：45 返回 18 个延迟级别的位点表（`SCHEDULE_TOPIC_XXXX` 队列 maxOffset）。测试 310 → 311。

---

## 1. 实现

- `protocol`：`GET_ALL_DELAY_OFFSET = 45`；
- `server` 45 处理：
  - 延迟级别 1..=18，对应 `SCHEDULE_TOPIC_XXXX` 的 queueId = level-1；
  - `offset = store.max_offset(schedule, queue_id)`；
  - body：`{"offsetTable": {"1": n, ..., "18": n}}`（对应 4.9.8 `ScheduleMessageService.encode()` 的核心字段）。

## 2. 测试（+1）

`admin_topics.rs::delay_offset_table_lists_levels`：
1. 请求 45 → SUCCESS；
2. `offsetTable` 含 18 个级别，键 `1` 与 `18` 存在。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 311 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 级数 | 固定 18（4.9.8 默认 messageDelayLevel 级数） |
| 值 | 对应调度队列的 maxOffset（非消息时间） |
| 未调度 | 全 0 |

## 4. 下一步

- R765：终审归档到 311 项；或实现 322 `QUERY_DATA_VERSION`。
