# R681 · Broker `--lazy-startup` 开关与 lazy 模式保护

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（把 lazy 原型变成可配置能力）
> 结果：broker 新增 `--lazy-startup`（默认关）；lazy 下 `SEARCH_OFFSET_BY_TIMESTAMP` 明确返回 `SYSTEM_ERROR`（而不是错误位点）。测试 267 → 268。

---

## 1. 实现

- `store`：
  - `open_lazy_with_options(...)`：与 broker 现有存储选项（shards/segment/index/格式）一致的 lazy 打开；
  - `lazy_mode()`：记录本次是否 lazy 打开（结构体新增 `lazy` 字段）。
- `main.rs`：新增
  ```
  --lazy-startup   # 默认 false
  ```
  为 true 时用 lazy 打开，否则保持原路径（回放/快照）。
- `server.rs`：lazy 模式下 `SEARCH_OFFSET_BY_TIMESTAMP(29)` 返回 `SYSTEM_ERROR` + `"lazy startup: search offset by timestamp needs the full message index"`（避免返回错误位点）。

## 2. 测试（+1）

`lazy_broker.rs::lazy_broker_serves_messages_and_guards_timestamp_search`：
1. 预写入 3 条消息的 store；
2. 以 `--lazy-startup` 启动 broker；
3. `PULL_MESSAGE`（queue 0 offset 0）→ `SUCCESS` 且 body 非空（证明 CQ 按需读取）；
4. `SEARCH_OFFSET_BY_TIMESTAMP` → `SYSTEM_ERROR`，remark 含 `lazy startup`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 268 passed / 0 failed
```

## 3. lazy 模式边界（文档化）

| 能力 | lazy 下 |
|---|---|
| 拉取/消费（CQ 按需读） | ✅ |
| 发送（继续按 CQ 长度追加） | ✅ |
| `SEARCH_OFFSET_BY_TIMESTAMP` | ❌ 明确 `SYSTEM_ERROR` |
| `topic_stats` / retention | 退化（不基于内存消息列表） |
| `VIEW_MESSAGE_BY_ID` / id 索引查询 | 不可用（index 未加载） |

## 4. 下一步

- R682：补齐 lazy 下 retention/统计的替代实现，或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
