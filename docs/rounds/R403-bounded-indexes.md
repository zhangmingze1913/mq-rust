# R403 · 限制内存索引上限（1M）

> 日期：2026-12-01  
> 结果：`msg_index` 与 `physical_index` 插入改为有界，超过 1,000,000 条目时淘汰任意旧条目，避免长跑无限增长。

---

## 1. 变更

```text
MAX_INDEX_ENTRIES = 1_000_000
bounded_insert(map, key, value):
    len >= cap -> remove one arbitrary key
    insert
```

用于：

- `msg_index: msg_id -> (topic, queue, offset)`
- `physical_index: physical_offset -> (topic, queue, offset)`

## 2. 动机

R402 1200s 出现 p99 217s、失败 11%；`msg_index`/`physical_index` 每条消息都会插入且无淘汰，是内存持续增长的主要候选。

## 3. 验证

```text
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 淘汰是任意键，不保证保留最新；
- 超过 1M 后按 msgId/物理偏移查询可能失败；
- 未做长跑 A/B。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```
