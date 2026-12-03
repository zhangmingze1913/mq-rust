# R551 · P0：可复现基准脚本 `scripts/bench-600.sh`

> 日期：2026-12-03  
> 结果：新增一键基准脚本，支持 CAP/NOWAIT/ASYNC/ELECTION/SNAPSHOT/FRESH；10s 冒烟通过（sent=4,352 failed=0）。

---

## 1. 脚本能力

```text
SECONDS CAP NOWAIT ASYNC ELECTION_MIN ELECTION_MAX SNAPSHOT FRESH
BROKER_IMAGE CLIENT_IMAGE
```

- 自动创建 `mqbench` 网络、namesrv、3 broker、命名卷；
- 可用 `FRESH=1` 重建容器与卷；
- 跑 FullLink 并把结果写入 `bench/<topic>-<seconds>.txt` 与 `bench/summary.txt`；
- 统计 `raft rpc timeout` 日志条数；
- 客户端有超时与清理，避免挂死。

## 2. 冒烟

```text
SECONDS=10 FRESH=1
FULL_LINK_RESULT sent=4352 failed=0 received=4352 p50=2672ms
rpc_timeouts=0
```

冷启动 p50 高属预期。

## 3. 修复过程

- 首次客户端用固定 `--add-host 172.18.0.2`，在 `mqbench` 网络下 DNS 不匹配；
- 改为依赖 Docker 网络别名解析；
- 客户端加 `timeout` 与 `docker rm -f`，防止挂死。

## 4. 下一步

- 用脚本跑 600s 基线（NOWAIT=1、CAP=32）；
- 记录 rpc timeouts、leader_changes、total。

## 5. 验证

```text
workspace: 140 项通过（脚本新增）
docs consistency: OK
```
