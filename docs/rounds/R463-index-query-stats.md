# R463 · IndexFile 查询次数/耗时统计

> 日期：2026-12-02  
> 结果：记录按 key 与按时间查询的次数和持锁耗时，`/raft/state` 暴露 `index_queries`、`index_query_us`。

---

## 1. 变更

- `record_index_query(micros)`：原子累计次数与微秒；
- `query_by_key`、`query_by_time` 在 `index.lock().get/query_by_time` 前后计时；
- Admin 新增：

```json
{"index_queries":0,"index_query_us":0}
```

## 2. 目的

验证 R462 的猜测：leader 的 IndexFile 写入慢，是否因为查询持有同一把锁。

## 3. 验证

```text
workspace: 135 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 计时包含等锁 + 查询；
- 只统计两个查询入口；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（135 项）
```
