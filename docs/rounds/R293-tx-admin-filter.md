# R293 · 事务待查过滤与 Op 查询分页

> 日期：2026-11-29  
> 结果：`/tx` 不再显示已有 Op 的 Half；`/tx/op` 支持 `limit` 查询。

---

## 1. 变更

- `pending_half()` 过滤 `op_done`：
  - 已 commit/rollback 但 HalfEntry 尚未清理的残留不会出现在 `/tx`；
- `GET /tx/op?limit=N`：
  - 默认 1000；
  - 上限 10,000；
  - 通过 `read(OP_TOPIC, 0, 0, limit)` 返回。

## 2. 测试

```text
workspace: 103 项通过
cargo fmt / clippy: 通过
```

现有 op/checkpoint 测试通过；`/tx` 与 `/tx/op` 无独立 HTTP 单测。

## 3. 边界

- `pending_half` 仍以内存 HalfEntry 为准；
- Op 查询无 offset 分页，只有 limit；
- 不是完整事务管理 API。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（103 项）
```
