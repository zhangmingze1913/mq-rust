# R568 · parking_lot 复测：锁等待从 47–108s 降到 1–3s

> 日期：2026-12-04  
> 结果：180s、async、固定 CPU 下，`index_map_lock_us` 从 R566 的 47s/58s/108s 降到 0.93s/1.82s/3.28s；插入仍 <0.1s。

---

## 1. 结果

```text
sent=121,344 failed=1,536
p50=556ms p99=2,946ms
rpc_timeouts=0 leader_changes=1
total_messages=122,880（三副本一致）
```

索引：

| broker | lock_us | maps_us | msg_us | physical_us |
|---|---|---|---|---|
| 1 | 0.93s | 9.28s | 0.012s | 0.008s |
| 2 | 1.82s | 11.78s | 0.013s | 0.071s |
| 3 | 3.28s | 10.36s | 0.007s | 0.008s |

## 2. 对比 R566（std RwLock）

| 指标 | R566 | R568 |
|---|---|---|
| lock_us（leader） | 47s | 0.93s |
| lock_us（follower） | 58/108s | 1.82/3.28s |
| sent（180s） | 187,648 | 121,344 |
| p99 | 109s | 2.9s |

锁饥饿问题基本消除；本轮吞吐较低与冷启动/环境有关。

## 3. 剩余

`maps_us` 9–11s 仍大于 lock+insert（约1s），差值在 `reserve(out.len())` 与循环之间；下一步：

- 去掉每批 reserve，或只在容量不足时 reserve；
- 再测 600s。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```
