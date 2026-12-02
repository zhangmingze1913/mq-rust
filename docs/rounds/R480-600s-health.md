# R480 · 600s 健康计数：apply_slow 20–29，apply_max 355s

> 日期：2026-12-03  
> 结果：group-commit 600s 发送 337,920，p50 108ms，p99 206s；`apply_slow` 20–29 次，最大 apply 355s，leader_changes=5。

---

## 1. 结果

```text
sent=337,920
failed=22,784
received=359,936
p50=108ms
p99=206,154ms
```

## 2. 健康计数

| broker | apply_max_us | apply_slow | leader_changes |
|---|---|---|---|
| broker-1 | 158.2M | 20 | 5 |
| broker-2 | 354.7M | 29 | 1 |
| broker-3 | 276.9M | 29 | 5 |

## 3. 分段

| broker | index_log | index_maps | index_file | persist | write |
|---|---|---|---|---|---|
| broker-1 | 250.9M | 54.2M | 6.1M | 48.9M | 10.3M |
| broker-2 | 386.5M | 58.0M | 8.7M | 30.9M | 10.2M |
| broker-3 | 261.6M | 172.3M | 3.7M | 45.0M | 13.3M |

## 4. 判断

- `apply_slow` 与 p99 206s 对应，最大单批 apply 355s；
- `index_log`/`index_maps` 是停顿主因；
- `writer_write` 只有 10–13M，磁盘写本身不是全部；
- leader_changes=5 说明期间发生多次选主，但慢批次数更多，写停顿更关键；
- 环境已不适合继续做吞吐结论。

## 5. 后续

- 需要稳定磁盘/独立机器；
- 在稳定环境复测同一镜像；
- 否则只保留诊断数据，不做性能宣称。

## 6. 质量门禁

```text
workspace: 136 项通过（代码未变）
```
