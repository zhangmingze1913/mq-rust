# R900 · lazy 索引构建改用 scan_each（+ bench-store 测量工具）

> 日期：2026-12-07
> 计划来源：R899 把非 lazy 重放改为流式扫描，lazy 的按 ID 索引构建仍是旧路径
> 结果：`ensure_lazy_id_index` 改用 `scan_each`；200k 条首次查询触发构建 **864ms vs 893ms（-3.2%，3/3 对更快）**；`bench-store` 新增 `--lookup-id`。

---

## 1. 改动

| 位置 | 之前 | 之后 |
|---|---|---|
| `ensure_lazy_id_index` | `log.scan()` → `Vec<Vec<u8>>` 再逐条 decode | `log.scan_each(|payload| decode…)`，单缓冲、边扫边建 |
| `bench-store` | 仅 `--open-only` / `--lazy-open` | 新增 `--lookup-id`：lazy 打开后触发一次按 ID 查询并计时 |

## 2. 测量（200,000 条，3 对交替）

| 对 | scan_each | baseline |
|---|---|---|
| 1 | 884ms | 895ms |
| 2 | 856ms | 872ms |
| 3 | 864ms | 893ms |
| 中位 | **864ms** | 893ms |

-3.2%，3/3 对更快；同时降低峰值内存（不再保留全部 payload）。

## 3. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 4. 下一步

- R901：写 **R888–R900 优化总结**（有效项 / 负结果 / 基线变化 / 复现命令），作为新目标的收尾证据。
