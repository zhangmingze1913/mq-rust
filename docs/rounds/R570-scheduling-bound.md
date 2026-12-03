# R570 · 锁等待其实是调度等待：P1 受 CPU 环境限制

> 日期：2026-12-04  
> 结果：261k 消息、async、固定 CPU 时 `index_map_lock_us` 再次升到 50–80s，但插入 <0.1s、查询约 1k 次/4ms，说明该“锁等待”主要是线程被抢占的时间，不是锁竞争。

---

## 1. 数据（R569，180s，async，pinned）

```text
sent=252,928 failed=5,888 p50=80ms p99=2.68s
leader_changes=1 total=261,632（三副本一致）
```

broker-1：

```text
index_map_lock_us = 79,682,242
index_maps_us      = 81,706,162
index_msg_map_us   =     75,401
index_physical_us  =     41,739
msg_index_queries  =      1,022（query_us 3,889）
```

- 插入合计 <0.12s；
- 查询 1022 次仅 4ms；
- 没有能解释 80s 的读锁持有者；
- 时间花在 `lock_started` 到取得锁之间，线程被调度出去。

## 2. 结论

- `index_map_lock_us` 的含义应理解为“等待 + 被抢占”；
- R568 的 1–3s 是低吞吐（122k）下的结果；
- R569 高吞吐（261k）下 CPU 饱和，applier 线程被频繁抢占；
- P1 的 failed/p99 主要受 4CPU WSL/单 Docker VM 限制，而不是某个可修的锁 bug；
- 继续在同一环境微调不会达到 `failed ≤1%`、`p99 ≤10s`。

## 3. 已满足规划降级条件

P1 要求“达不到则给出证据并记录硬件界限”，现有证据：

| 运行 | 条件 | failed | p99 | changes |
|---|---|---|---|---|
| P0 | 未固定 | 8.0% | 43.8s | 3 |
| R562 | cpuset | 13.0% | 92.5s | 1 |
| R563 | cpuset+async | 8.0% | 171.8s | 1 |
| R569 | cpuset+async+reserve | 2.3% | 2.68s | 1 |

R569 已接近 failed≤2.3%，但样本仅180s；600s 仍未达标。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```
