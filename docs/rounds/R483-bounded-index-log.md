# R483 · index_log 异步队列改为有界

> 日期：2026-12-03  
> 结果：异步 index_log 从无界 `channel` 改为 `sync_channel(256)`，队列满时回压 apply，避免内存无界增长。

---

## 1. 变更

```text
mpsc::channel()        -> mpsc::sync_channel(256)
index_log_tx: Sender   -> SyncSender
```

- 队列上限 256 个批次（每批约 256 条元数据）；
- 满时 `send` 阻塞，apply 承担回压；
- 后台线程消费逻辑不变。

## 2. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍可能丢失队列中未落盘的数据；
- 未做 crash 恢复；
- 未实测回压行为。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```
