# R274 · IndexFile 核心实现

> 日期：2026-11-29  
> 结果：新增 RocketMQ 结构对齐的 IndexFile（40B Header + 5,000,000 Slot + 20,000,000 Entry = 420,000,040B），支持 put/get/时间查询/重开。

---

## 1. 实现

文件：`crates/mq-store/src/index.rs`。

```text
Header 40B:
  begin/end timestamp, begin/end phyOffset, slot_count, index_count
Slots: 5,000,000 × 4B（1-based 索引位置，0 为空）
Entries: 20,000,000 × 20B:
  key_hash u32 + phy_offset i64 + time_diff_ms u32 + next_index u32
总计: 420,000,040B
```

- `put(key, phy_offset, timestamp_ms)`：CRC32C 哈希、槽位头插、冲突链；
- `get(key, max)`：遍历冲突链，返回候选 offset/timestamp；
- `query_by_time(from, to, max)`：按时间区间扫描；
- `open_with_capacity` 支持测试用小容量；
- `sync()` 持久化。

## 2. 测试

```text
mq-store: 11 项通过（新增 2 项）
workspace: 96 项通过
```

新增测试：
- 4 槽位/64 条目强制哈希冲突，写入 20 key，重开后仍可查；
- 默认容量断言 `420,000,040`。

## 3. 边界

- 哈希算法为 CRC32C，RocketMQ 历史 `UtilAll.hash` 不同，**结构兼容但文件级不互操作**；
- 尚未接入 Broker 写入/查询，R2 完成；
- 尚未 mmap，R3 完成。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（96 项）
```
