# R738 · lazy 下的索引查询改为按需扫描

> 日期：2026-12-06
> 计划来源：[R737](../rounds/R737-gap-recheck.md) 剩余差距（lazy 下 `/index/query` 为空）
> 结果：lazy 启动时 `query_by_time`/`query_by_key` 不再依赖未构建的索引，改为按需扫描 CQ；管理面 `/index/query` 在 lazy 下也能返回消息。测试 299 → 300。

---

## 1. 变更

`store.rs`：

- `query_by_time`：`self.lazy` 时调用 `lazy_scan_messages(None, max, |m| store_timestamp ∈ [from, to])`；
- `query_by_key`：`self.lazy` 时扫描指定 topic，匹配 `KEYS` 属性（空格/逗号分隔）；
- 新增 `lazy_scan_messages`：遍历 topic/queue，以 64 条批量 `read` 扫描 CQ，命中即收集，达到 `max` 提前返回；
- 新增 `stored_properties`（`\u{2}` 分隔、`\u{1}` 键值对）解析属性。

## 2. 测试（+1）

`store_lazy.rs::lazy_index_queries_scan_on_demand`：
1. 普通 open 写 3 条消息后关闭；
2. `open_lazy` 重新打开；
3. `query_by_time(0, i64::MAX, 10)` → 3 条；
4. `query_by_key("lazy-topic", "no-such-key", 10)` → 空（不误报）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 300 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 代价 | lazy 查询是 O(消息数) 扫描，适合管理面小批量，不适合高频 |
| 索引 | 非 lazy 仍走 IndexFile |
| `/index/query` | lazy 下现在能返回结果（此前为空） |

## 4. 下一步

- R739：用 `/index/query` 对 lazy broker 做一次端到端验证（R717 脚本可扩展），或终审归档到 300 项。
