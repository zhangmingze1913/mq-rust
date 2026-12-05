# R684 · lazy 模式 commitlog 物理裁剪（基于 CQ 头）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy commitlog 裁剪）
> 结果：`trim_commitlogs()` 在 lazy 模式下改用**每个队列 CQ 首条的 commitlog offset** 计算可裁剪分片截断点，裁剪过期段。测试 271 → 272。

---

## 1. 实现

- 新增 `first_cq_physical(topic, queue_id)`：优先读内存 CQ 缓存，否则按需 `ConsumeQueue::open_with_segment_naming`，`read(0,1)` 取首条 `commitlog_offset`；
- `trim_commitlogs()`：
  - 非 lazy：仍用 `queue.messages.first().physical_offset`（原行为）；
  - lazy：用 `first_cq_physical(...)`；
  - 其余按分片取最小值、删除段、累计 `freed` 的逻辑不变。

## 2. 测试（+1）

`lazy_trim_uses_the_cq_head`：
1. 以 `segment_bytes=400` 打开 store，写入 9 条（产生多个 commitlog 段），记录 `commitlog-0` 文件数；
2. 以相同选项 `open_lazy_with_options` 打开；
3. `retain(1, 0, 0)` → 丢弃 8 条（CQ 头推进到第 8 条）；
4. `trim_commitlogs()` → `freed > 0`，且 `commitlog-0` 文件数减少。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 272 passed / 0 failed
```

## 3. lazy 能力矩阵（更新）

| 能力 | lazy 下 |
|---|---|
| 拉取/消费、发送 | ✅ |
| `topic_stats`（计数） | ✅（CQ 长度） |
| `retain(max_messages)` | ✅（R683） |
| `trim_commitlogs()` | ✅（本轮，CQ 头驱动） |
| `SEARCH_OFFSET_BY_TIMESTAMP` / `VIEW_MESSAGE_BY_ID` | ❌ 明确报错（R681/R682） |
| `max_bytes`/`max_age` retention | ⚠️ 忽略并告警 |

## 4. 下一步

- R685：lazy 下 id 索引按需加载（`VIEW_MESSAGE_BY_ID` 可用）；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
