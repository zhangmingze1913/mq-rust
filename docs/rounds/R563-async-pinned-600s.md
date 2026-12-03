# R563 · async + 固定 CPU 600s：index_log 降，index_maps 成新瓶颈

> 日期：2026-12-04  
> 结果：`ASYNC=1` + cpuset 固定，600s `sent=453,632 failed=36,352`、p99 171s；`index_log_us` 从 106s 降到 1.3s，但 `index_maps_us` 升到 375s。

---

## 1. 结果

```text
sent=453,632 failed=36,352 (8.0%)
p50=78ms p99=171,752ms
rpc_timeouts=35 leader_changes=1
total_messages=503,296（三副本一致）
```

阶段：

```text
rpc_exchange_us=600,288,056
rpc_connect_us=191,958,064
index_maps_us=375,137,950
index_us=378,307,303
index_log_us=1,360,356
persist_us=83,716,164
dedup_us=47,673,194
writer_recv_us=82,137,669
apply_slow=38
```

## 2. 对比（固定 cpuset）

| 运行 | ASYNC | sent | failed | p50 | p99 | changes |
|---|---|---|---|---|---|---|
| R562 | 0 | 316,160 | 40,960 | 453ms | 92.5s | 1 |
| R563 | 1 | 453,632 | 36,352 | 78ms | 171.8s | 1 |

## 3. 判读

- async 确实消除了 index_log 的 106s；
- 但 `index_maps_us` 从 55s 涨到 375s，成为最大阶段；
- p99 反而更差，说明长尾转移到内存索引；
- failed 略降，p50 明显改善。

## 4. 下一步

- 分析 `index_maps` 实现：锁、HashMap 扩容、每消息开销；
- 考虑批量插入/预分配/分片；
- 仍不宣称达标。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```
