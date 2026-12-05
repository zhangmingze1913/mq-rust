# R686 · lazy 模式 `VIEW_MESSAGE_BY_ID` 可用（CQ 反查 physical offset）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy physical 查询）
> 结果：lazy 下 `find_by_physical` 不再依赖未加载的 `physical_index`，改为扫描 CQ 条目匹配 commitlog offset 后按需读取；`VIEW_MESSAGE_BY_ID` 的 lazy 保护移除，命令真正可用。测试保持 273。

---

## 1. 实现

- `message_by_physical(offset)` 的 lazy 分支：
  1. 遍历 topic/queue，按需打开 CQ；
  2. 分块 `read` 条目，找到 `entry.commitlog_offset == offset` 的条目；
  3. 用其队列位置 `base_offset + i` 调 `read(...)`（CQ → commitlog 按需读）返回消息。
- `server.rs` 移除 `VIEW_MESSAGE_BY_ID if lazy_mode` 的 `SYSTEM_ERROR` 保护。
- 非 lazy 路径不变（仍用 `physical_index`）。

## 2. 测试（扩展，不新增计数）

`lazy_broker.rs`：
1. 预写入 3 条并记录第 0 条的 `physical_offset`；
2. `--lazy-startup` 启动 broker；
3. `VIEW_MESSAGE_BY_ID(offset=first_physical)` → `SUCCESS` 且 body 非空（此前断言为 `SYSTEM_ERROR`）；
4. `SEARCH_OFFSET_BY_TIMESTAMP` 仍为 `SYSTEM_ERROR`（R681 保护不变）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 273 passed / 0 failed
```

## 3. lazy 能力矩阵（更新）

| 能力 | lazy 下 |
|---|---|
| 拉取/消费、发送 | ✅ |
| `topic_stats` 计数 | ✅ |
| `retain(max_messages)` / `trim_commitlogs` | ✅ |
| `message_by_id` | ✅ 首次查询构建 id 索引 |
| **`VIEW_MESSAGE_BY_ID`（physical）** | ✅ 本轮：CQ 反查 + 按需读取 |
| `SEARCH_OFFSET_BY_TIMESTAMP` | ❌ 明确 `SYSTEM_ERROR` |
| `max_bytes`/`max_age` retention | ⚠️ 忽略并告警 |

## 4. 注意

- physical 查询每次扫描 CQ（无 physical_index 缓存），大 topic 下延迟随 CQ 长度增长；
- 若需低延迟，可后续在 lazy 下按需构建 `physical_index`（与 id 索引同一次解码合并）。

## 5. 下一步

- R687：lazy 下时间戳偏移搜索（解码 commitlog 构建时间索引）或物理索引缓存；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
