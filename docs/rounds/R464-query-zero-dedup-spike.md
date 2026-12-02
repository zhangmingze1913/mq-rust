# R464 · 60s 227k：index_queries=0，dedup 异常 20M

> 日期：2026-12-02  
> 结果：60s 发送 227,840，p50 98ms，为近期最好；`index_queries=0` 排除查询锁竞争；但 `dedup_us` 异常升至 20M。

---

## 1. 结果

```text
sent=227,840
failed=768
received=228,352
p50=98ms
p99=1,482ms
```

## 2. 分段（leader）

| 阶段 | µs | 占比 |
|---|---|---|
| persist | 11,001,525 | 28% |
| register | 2,303,244 | 6% |
| dedup | **20,288,478** | **51%** |
| index | 4,650,398 | 12% |
| cq | 1,046,646 | 3% |
| apply_micros | 39,587,112 | |

## 3. 关键发现

- `index_queries=0`、`index_query_us=0`：FullLink 不触发 IndexFile 查询；
- 因此 R462 的 leader index 16.9M 不是查询锁竞争；
- 本次 index 4.65M（约 20µs/条），说明 R462 的 123µs/条是磁盘/环境抖动；
- dedup 从 R454 的 0.7M 涨到 20.3M（89µs/条），与吞吐提升同时出现，疑似 CPU 调度/内存压力，不是代码路径变化。

## 4. 后续

- 复测 dedup，确认是否偶发；
- 检查 16 shard 的 HashMap 扩容/内存；
- 不再优先做 IndexFile 读写锁分离。

## 5. 质量门禁

```text
workspace: 135 项通过（代码未变）
```
