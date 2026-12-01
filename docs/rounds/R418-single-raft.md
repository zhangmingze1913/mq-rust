# R418 · 单副本 Raft 600s：634,880，p99 117s

> 日期：2026-12-01  
> 结果：单 broker + 单副本 Raft 仍只有 634,880，p99 117s；说明瓶颈不只在“复制到 2 个 follower”。

---

## 1. 结果

```text
sent=634,880
failed=58,368
received=713,216
p50=97ms
p99=117,128ms
```

20s 预热：`sent=24,576 p50=352ms p99=951ms`。

## 2. 对照

| 配置 | sent | p50 | p99 |
|---|---|---|---|
| 3 副本 Raft | 1.0–1.14M | 88–100ms | 13–53s |
| 无 Raft | 4.92M | 34ms | 1s |
| **单副本 Raft（单 broker）** | **634,880** | 97ms | 117s |

## 3. 判断

- 单副本没有复制成本，仍低于三副本，说明单 broker 承载 8 队列/消费也被压满；
- 还可能受单 broker 状态机 apply、commitlog、WSL 调度影响；
- 该基线不干净（broker 数不同），不能直接分离协议开销。

## 4. 后续

- 用 3 broker、每 broker 单副本 Raft（各自独立组），保持负载分布；
- 或直接对 `client_write`/apply 做 CPU profile；
- 不再用该配置下结论。

## 5. 质量门禁

```text
workspace: 130 项通过（代码未变）
```
