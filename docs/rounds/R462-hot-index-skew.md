# R462 · 热态 60s：leader index 16.9M，follower 仅 0.6–1.5M

> 日期：2026-12-02  
> 结果：60s 发送 30,720，p50 632ms；leader `index_us=16.9M`，两个 follower 仅 1.48M / 0.64M，leader 的 IndexFile 写入明显更慢。

---

## 1. 结果

```text
sent=30,720
failed=2,560
received=33,024
p50=632ms
p99=15,876ms
```

## 2. 分段

| broker | apply_micros | persist | register | index | cq |
|---|---|---|---|---|---|
| broker-1（leader） | 31.0M | 10.4M | 2.5M | **16.9M** | 0.63M |
| broker-2 | 21.3M | 16.0M | 2.6M | 1.48M | 0.55M |
| broker-3 | 17.6M | 13.6M | 2.5M | 0.64M | 0.48M |

- 同一批 136,960 条消息；
- leader index 123µs/条，follower 4.7–10.8µs/条；
- follower persist 占 75–77%，leader persist 34%。

## 3. 判断

- leader 的 IndexFile 写入比 follower 慢 10–20 倍；
- 可能原因：leader 同时处理索引查询（读锁竞争）、mmap 缺页、磁盘局部性；
- 不能排除环境 I/O 抖动；
- 下一步应分离 IndexFile 读写锁或统计查询次数。

## 4. 后续

- 记录 IndexFile 查询次数与持锁时间；
- 评估读写锁分离/无锁查询；
- 换稳定磁盘复测。

## 5. 质量门禁

```text
workspace: 135 项通过（代码未变）
```
