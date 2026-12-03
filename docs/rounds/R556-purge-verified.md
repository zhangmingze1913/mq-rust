# R556 · P2 验证：keep=0 全量 purge 后重启 total 一致

> 日期：2026-12-04  
> 结果：`MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP=0`、快照间隔 30s，raft.log 从数 MB 缩到 57B；优雅停止/重启后三副本 total 24064 一致，log 仍为 168B。

---

## 1. 写入

```text
FULL_LINK_RESULT sent=23,040 failed=1,536 received=24,064
p50=685ms p99=8,989ms
三副本 total=24,064 last_applied=95
```

## 2. purge 效果

```text
/data/raft.log      57 B
/data/raft.snapshot 1.2 MB
```

keep=0 表示快照覆盖的日志全部可 purge；openraft 已将日志清空，只保留快照。

## 3. 优雅停止 + 重启

```text
docker stop -t 30 三个 broker
start-purge.sh（同卷）
三副本 leader_changes=1 total=24,064
/data/raft.log      168 B
/data/raft.snapshot 1.2 MB
```

## 4. 结论

- 安全 purge 路径可用：快照落盘后再 purge，日志不无限增长；
- 重启只依赖快照也能恢复 total 与状态机；
- keep=0 是极端配置；生产建议保留一定窗口（如 10k–100k）。

## 5. 代价

- 快照间隔 30s + 频繁 purge 时，60s 吞吐明显下降（23k）；
- 需要按 RTO/磁盘权衡 keep 与快照间隔。

## 6. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 7. 后续

- keep=10k/100k 的 600s 对比；
- purge 指标（first/last/purged index）加入 `/raft/state`；
- 与 P3 kind/PVC 结合验证。
