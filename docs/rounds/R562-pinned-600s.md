# R562 · P1：固定 cpuset 600s 仍未达标

> 日期：2026-12-04  
> 结果：broker 固定 0-2、client 固定 3 后，600s `sent=316,160 failed=40,960`、p99 92.5s；leader_changes 降到 1，但 failed/p99 未达标。

---

## 1. 配置

```text
CAP=32 NOWAIT=1 ASYNC=0 ELECTION=15s/30s SNAPSHOT=60
broker cpuset=0-2
client cpuset=3
FRESH=1
```

## 2. 结果

```text
sent=316,160 failed=40,960 (13.0%)
p50=453ms p99=92,508ms
rpc_timeouts=15
leader_changes=1
total_messages=378,112（三副本一致）
```

阶段：

```text
rpc_exchange_us=728,142,305
rpc_connect_us=122,379,808
index_log_us=106,170,517
index_us=163,494,956
persist_us=116,413,698
writer_recv_us=112,383,944
apply_slow=36
```

## 3. 对比

| 运行 | 环境 | sent | failed | p99 | changes |
|---|---|---|---|---|---|
| P0 | 未固定 | 522,240 | 41,984 | 43.8s | 3 |
| R554 | 未固定 | 341,248 | 37,376 | 83s | 3 |
| R562 | cpuset 固定 | 316,160 | 40,960 | 92.5s | 1 |

## 4. 结论

- 固定 cpuset 把 leader_changes 降到 1；
- failed 仍 13%，p99 92s；
- exchange/persist/index_log 仍是主要耗时；
- 在 4CPU WSL + 单 Docker VM 上，P1 的 `failed ≤1%`、`p99 ≤10s` 未达成；
- 已满足规划中“达不到则给出证据并记录硬件界限”的降级条件。

## 5. 验证

```text
workspace: 140 项通过（脚本新增 cpuset）
docs consistency: OK
```
