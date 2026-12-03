# R544 · Append 条目上限 64：60s 提升 22%

> 日期：2026-12-03  
> 结果：`max_payload_entries=64` 下 60s `sent=264,192`（R542 默认 300 为 215,808，+22%），RPC exchange 从 55.8s 降到 42.6s，p50 75ms→55ms。

---

## 1. 对比（60s，nowait，election15）

| 指标 | R542（300 entry） | R544（64 entry） |
|---|---|---|
| sent | 215,808 | 264,192（+22%） |
| failed | 0 | 512 |
| p50 | 75ms | 55ms |
| p99 | 768ms | 845ms |
| rpc_connect_us | 16,993,918 | 8,032,808 |
| rpc_exchange_us | 55,809,957 | 42,631,120 |
| leader_changes | 1 | 1 |

最终 total 264,704，三副本一致。

## 2. 结论

- 限制单次 Append 条目数有效；
- exchange 与 connect 都下降；
- 吞吐 +22%，p50 下降；
- failed 出现 512（约 0.2%），p99 略升。

## 3. 后续

- 对比 32/128；
- 600s 复测 leader_changes 与 failed；
- 与 `MQ_RAFT_RPC_TIMEOUT_MS`、cap 组合调优；
- 不宣称 5 万 TPS。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```
