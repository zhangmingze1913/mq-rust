# R889 · 消息索引二次重构：双锁 → 单锁

> 日期：2026-12-07
> 计划来源：R888 剖析显示 dedup+索引约 17.5µs/条，其中包含两次独立写锁
> 结果：`msg_index`/`physical_index` 合并为 `MessageIndexMaps` + 单把 RwLock；A/B 中位 +3.5%（噪声内），按结构简化保留。

---

## 1. 改动

| 项 | 之前 | 之后 |
|---|---|---|
| 索引存储 | `msg_index: RwLock<HashMap<..>>` + `physical_index: RwLock<HashMap<..>>` | `message_indexes: RwLock<MessageIndexMaps { by_id, by_physical }>` |
| 每次追加锁次数 | 2 次写锁 | 1 次写锁 |
| 调整点 | — | open 恢复、batch、retention 重写、register、compact、按 ID/物理偏移查询、topic 删除 retain |

语义不变；`find_by_physical` 与恢复测试通过。

## 2. A/B（交错 5 对）

| 对 | merged | previous |
|---|---|---|
| 1 | 9,443 | 11,148 |
| 2 | 9,625 | 11,186 |
| 3 | 11,587 | 11,142 |
| 4 | 11,561 | 11,926 |
| 5 | 12,173 | *无效（AddrInUse）* |
| 中位（有效） | 11,561 | 11,167 |

结论：**+3.5% 中位但不稳定**（前两对更慢、宿主漂移大），不作为性能承诺；保留原因是少一把锁、结构更简单。

## 3. 过程问题（已修复）

- 编辑后未在仓库侧格式化，导致 quick 的 `cargo fmt --check` 失败；已在 WSL 格式化后同步回仓库并重跑通过；
- A/B 第 5 对 previous 因 namesrv 端口复用 `AddrInUse` 全部失败，属压测脚本问题（与代码无关）。

## 4. 验证

```text
cargo fmt --check → 通过；clippy -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
acceptance.sh quick → QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=333
```

## 5. 下一步

- R890：转向 dedup 键分配（每条约 2 次 String 克隆）或 index log 写入批量化；继续 A/B + 回归。
