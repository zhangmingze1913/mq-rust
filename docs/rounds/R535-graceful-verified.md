# R535 · SIGTERM 优雅关闭验证通过

> 日期：2026-12-03  
> 结果：`docker stop` 三个 broker 后，日志均出现 `snapshot persisted on shutdown`；重启后三副本 `total_messages=75008` 完全一致。

---

## 1. 写入

```text
sent=75,008 failed=0 received=75,008
p50=123ms p99=782ms
三副本 total_messages=75008 last_applied=294
```

## 2. 优雅停止

```text
docker stop -t 30 mq-broker-1/2/3
grep "snapshot persisted on shutdown"：
  mq-broker-1 1
  mq-broker-2 1
  mq-broker-3 1
```

## 3. 重启

```text
三副本 total_messages=75008
```

## 4. 结论

- SIGTERM 路径触发 `snapshot_now()`；
- 正常停止后重启 total 不丢；
- 与 R520/R522 的 `rm -f`（SIGKILL）路径互补：
  - SIGTERM：落快照；
  - SIGKILL：依赖每 entry 持久化 applied + 60s 快照。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 6. 后续

- K8s preStop / terminationGracePeriodSeconds；
- 快照写入对停止时间的影响；
- `kill -9` 窗口的最后一条 applied。
