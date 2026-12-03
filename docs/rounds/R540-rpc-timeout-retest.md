# R540 · RPC 超时 5s 复测：失败降 11%，选主仍在

> 日期：2026-12-03  
> 结果：5s RPC 超时下 600s `sent=626,688 failed=22,016`（R537 为 26,624），`raft rpc timeout` 日志 13 条，leader_changes 仍为 3。

---

## 1. 对比

| 指标 | R537（2s） | R540（5s） |
|---|---|---|
| sent | 615,680 | 626,688 |
| failed | 24,832 | 22,016（-11%） |
| p50 | 81ms | 181ms |
| p99 | 11,637ms | 11,505ms |
| total | 637,952 | 662,272（三副本一致） |
| leader_changes | 3 | 3 |
| raft rpc timeout | 频繁 | 13 条 |

## 2. 结论

- 放宽 RPC 超时减少了复制超时日志与失败数；
- p99 基本不变；
- leader_changes 仍为 3，说明还有 >15s 的停顿或心跳丢失；
- p50 变高，可能因超时窗口变长，慢请求占比变化。

## 3. 后续

- 查 leader_changes 的具体时间点与当时 I/O；
- 心跳/复制是否共用连接被大响应阻塞；
- 固定 CPU 复测；
- 不宣称稳定 5 万 TPS。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```
