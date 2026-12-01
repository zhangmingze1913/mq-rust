# R375 · 增大 purge_batch_size 未解决 raft.log 增长

> 日期：2026-12-01  
> 结果：将 `purge_batch_size` 16→100,000 后，300s 测试未产出结果，`raft.log` 反而到 272MB；已回退。

---

## 1. 尝试

```text
openraft Config:
purge_batch_size: 16 -> 100_000
```

目标：让每次快照清理更多日志。

## 2. 结果

- 300s 测试未打印 `FULL_LINK_RESULT`（异常/超时）；
- 测试后 `/data/raft.log` = 272MB；
- 对照 R374 600s 221MB，不能证明改善。

## 3. 处理

```text
git checkout -- crates/mq-raft/src/lib.rs
```

恢复 `purge_batch_size: 16`；mq-raft 8 项测试通过。

## 4. 判断

- 问题不在单次 purge 批量；
- 可能快照未持久化/未触发 openraft purge，或 DiskLogStore 自身不截断；
- 需要检查快照文件与 `purge_upto` 调用。

## 5. 质量门禁

```text
mq-raft: 8 项通过
workspace: 120 项通过（代码恢复）
```
