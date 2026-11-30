# R356 · IndexFile 时间查询二分查找

> 日期：2026-11-30  
> 结果：`query_by_time` 从全量 20M 条目扫描改为按时间戳二分定位，再顺序收集结果；新增边界测试。

---

## 1. 变更

```text
if index_count == 0 || from > to -> empty
binary search first entry.timestamp >= from
scan until timestamp > to or max reached
dedup by phy_offset
```

`entry_meta(position)` 读取 phy_offset 与 begin_timestamp+diff。

## 2. 复杂度

- 旧：O(index_count)（默认 20M 条目）
- 新：O(log N + 返回条数)

## 3. 测试

新增 `time_query_uses_timestamp_bounds`：

```text
1000/2000/3000 -> [1500,2500] 返回 1（200）
[2500,3500] 返回 1
[4000,5000] 返回空
```

```text
mq-store index: 5 项通过
workspace: 119 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 依赖条目时间戳单调；时钟回拨时可能漏查；
- 仍保留 dedup。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（119 项）
```
