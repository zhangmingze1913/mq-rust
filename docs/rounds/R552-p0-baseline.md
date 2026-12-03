# R552 · P0 基线：522k/41,984，p99 43.8s

> 日期：2026-12-03  
> 结果：`scripts/bench-600.sh` 首次 600s 基线（FRESH=1、NOWAIT=1、CAP=32）`sent=522,240 failed=41,984`，p50 115ms、p99 43.8s、rpc timeout 22 条、leader_changes=3。

---

## 1. 结果

```text
FULL_LINK_RESULT sent=522240 failed=41984 received=577536
p50=115ms p99=43845ms seconds=600
rpc_timeouts=22
```

leader 状态：

```text
total_messages=579584
leader=1 leader_changes=3
rpc_connect_us=88,427,754
rpc_exchange_us=715,284,695
index_log_us=106,651,295
index_us=151,184,628
persist_us=87,449,774
writer_recv_us=85,572,888
```

## 2. 判读

- exchange 累计 715s，是最大项；
- index_log/index 合计 258s；
- 仍有 3 次选主、22 次 RPC 超时；
- 失败率 8.0%（41984/522240）。

## 3. 脚本改进

- 客户端去掉固定 `--add-host`，依赖 Docker 网络别名；
- 客户端加超时与清理；
- summary 增加三个 broker 的 `/raft/state`（用 busybox wget 采集）。

## 4. 下一步

- P1：针对 exchange 与选主做单变量实验；
- 先跑 32/16/64 的 600s 分布；
- 固定 cpuset 或降低后台负载后再判断。

## 5. 验证

```text
workspace: 140 项通过（脚本/文档改动）
docs consistency: OK
```
