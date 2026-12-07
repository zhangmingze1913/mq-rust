# R899 · 启动重放优化：scan_each 去掉每条记录的缓冲分配

> 日期：2026-12-07
> 计划来源：启动/迁移路径（R898 后避开锁分片方向）
> 结果：`CommitLog::scan_each` + 扫描时直接解码；50k 消息启动 **1,314ms vs 1,440ms（-8.8%）**，3 对全部更快；quick 全绿。

---

## 1. 改动

| 位置 | 之前 | 之后 |
|---|---|---|
| `mq-store` | `scan()` 返回 `Vec<Vec<u8>>`：每条记录 `seek` + 分配一个 payload Vec | 新增 `scan_each(visit)`：顺序读、复用单缓冲 |
| `mq-broker` 启动 | 先收集 payload，重放时再逐条 `decode`（失败回退 JSON） | 扫描回调中直接 decode 成 `StoredMessage`，重放不再解码 |

语义不变；损坏记录仍按原逻辑跳过并告警。

## 2. 启动耗时（50,000 条，3 对交替，全新 store 拷贝）

| 对 | scan_each | baseline |
|---|---|---|
| 1 | 1,318ms | 1,366ms |
| 2 | 1,310ms | 1,440ms |
| 3 | 1,314ms | 1,506ms |
| 中位 | **1,314ms** | 1,440ms |

-8.8%，每对均更快；换算 100k 约省 0.25s。

## 3. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 4. 下一步

- R900：把同样思路用于 lazy 索引构建（`ensure_lazy_id_index` 仍用 `scan()`）与迁移扫描；随后做一次 9 轮优化总结文档。
