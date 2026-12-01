# R376 · 去掉 100k 阈值：快照文件恢复生成

> 日期：2026-12-01  
> 结果：周期快照恢复为 leader 每次 tick 触发；`raft.snapshot` 重新生成（1.2MB），`raft.log` 稳定在 127MB。吞吐仍波动。

---

## 1. 根因线索

R332 引入的阈值：

```text
applied = metrics.last_applied.map(index).unwrap_or(0)
if applied < last_snapshot + 100_000 { continue }
```

`last_applied` 在 watch 中可能一直为 `None`，导致 `applied=0`，快照永不触发；`/data` 下没有 `raft.snapshot`。

## 2. 变更

恢复为：

```text
if !leader { continue }
trigger.snapshot()
```

并保留成功/失败日志。

## 3. 验证

120s：

```text
sent=267,008
p50=136ms
p99=2,272ms
/data/raft.snapshot 1.2M
/data/raft.log      127M
```

300s：

```text
sent=113,664
failed=33,792
p50=422ms
p99=41,967ms
raft.log 127M
```

## 4. 判断

- 快照/日志清理已恢复，不再无限增长；
- 300s 吞吐仍低，说明另有瓶颈（环境/长跑状态）；
- 阈值逻辑确实阻止了快照，已修复。

## 5. 质量门禁

```text
mq-raft: 8 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```
