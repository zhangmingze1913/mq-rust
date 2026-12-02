# R487 · index_log 队列深度指标

> 日期：2026-12-03  
> 结果：`/raft/state` 新增 `index_log_pending`，异步队列的入队/出队计数可观测。

---

## 1. 变更

- 静态 `INDEX_LOG_PENDING`；
- apply `tx.send` 前 +1；
- 后台线程 `append_batch` 后 -1；
- `index_log_pending()` 暴露；
- Admin 新增：

```json
{"index_log_pending":0}
```

## 2. 用途

- 观察有界队列（256）是否打满；
- 判断异步 index_log 是否形成回压；
- 关联 `index_log_us` 与队列深度。

## 3. 验证

```text
workspace: 137 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只统计异步模式；
- 同步模式恒为 0；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（137 项）
```
