# R276 · 同步/异步刷盘模式

> 日期：2026-11-29  
> 结果：新增 `--flush-disk-type sync|async`；sync 模式在返回前 `sync_data`，async 保持后台周期刷盘。mmap 待下一轮。

---

## 1. 实现

- `BrokerStore` 增加 `sync_flush: AtomicBool`：
  - `set_sync_flush(true)`；
  - `sync_flush()` 查询；
- 写入路径：
  - 单条 append：`CommitLog::append` 后若 sync，调用 `log.sync()`；
  - 批量 append：`CommitLog::append_batch` 后若 sync，调用 `log.sync()`；
  - group writer：`submit`/`submit_batch` 后若 sync，调用 `writer.sync()`；
- Broker 参数：

```text
--flush-disk-type async   # 默认；PageCache + 后台 flush
--flush-disk-type sync    # 每次写入后 sync_data 再 ACK
```

## 2. 测试

新增 `sync_flush_mode_persists_before_ack`：

```text
set_sync_flush(true)
append SYNC-1
重开 store
find_by_msg_id(SYNC-1) -> 存在
```

```text
workspace: 98 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 这是“写后 sync”语义，不是 RocketMQ 的刷盘线程 + 组提交实现；
- 尚未 mmap，R3 的 mmap 部分留到下一轮；
- sync 模式会显著降低吞吐，需在性能矩阵中对比。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（98 项）
```
