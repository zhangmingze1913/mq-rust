# R575 · M1.1：刷盘语义（SYNC/ASYNC、FLUSH_DISK_TIMEOUT、CQ/Index fsync）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M1 第 1 项（G3）
> 结果：`--flush-disk-type` 显式校验；SYNC 模式超过 `MQ_FLUSH_TIMEOUT_MS`（默认 5000）返回 `FLUSH_DISK_TIMEOUT(10)`；`BrokerStore::sync()` 覆盖 ConsumeQueue、IndexFile、op/offset 日志（此前只 fsync commitlog 家族）。测试 150 → 152。

---

## 1. 上游语义（4.9.8）

| 项 | RocketMQ | 本轮之前 | 现在 |
|---|---|---|---|
| 刷盘类型 | `FlushDiskType.SYNC/ASYNC`，非法值启动失败 | 任何非 `sync` 字符串静默当 async | 只接受 `sync`/`async`，否则启动报错 |
| SYNC 超时 | `syncFlushTimeout`（默认 5000ms）超时返回 `FLUSH_DISK_TIMEOUT(10)`，消息可能已落盘 | 永远返回 SUCCESS | 超时返回 10 + `warn!` 日志 |
| SYNC 覆盖范围 | CommitLog + ConsumeQueue + IndexFile（dispatch 完成才 ack） | 只 fsync commitlog/half/retry/delay | 增加 CQ、IndexFile（mmap flush）、op/offset 日志 |
| ASYNC | `FlushRealTimeService` 500ms + `flushLeastPages=4` | 后台每 1000ms 全量 fsync | 未变（见 §4） |
| 组提交 | `GroupCommitService`（默认） | 无 | 未做（见 §4） |

依据：`MessageStoreConfig#flushDiskType/syncFlushTimeout`、`CommitLog#handleDiskFlush`、`GroupCommitService`/`FlushRealTimeService`。

---

## 2. 实现

`crates/mq-broker/src/store.rs`
- `BrokerStore::sync()` 增加：`op_log`、`offset_log`、所有 `ConsumeQueue::sync()`、`IndexFile::flush()`。
- `BrokerStore::flush_timeout_ms()`：读 `MQ_FLUSH_TIMEOUT_MS`（默认 5000）。

`crates/mq-store/src/index.rs`
- 新增 `IndexFile::flush()`（`MmapMut::flush`），供 SYNC 模式强制落盘。

`crates/mq-broker/src/main.rs`
- `--flush-disk-type` 仅接受 `sync`/`async`，非法值直接启动失败。

`crates/mq-broker/src/server.rs`
- 发送路径记录 append 耗时 `append_elapsed_ms`；
- `flush_timeout_exceeded(sync, elapsed, timeout)` 决定返回码：SYNC 且超时 → `FLUSH_DISK_TIMEOUT(10)`，否则 `SUCCESS`。

**注意**：超时语义与上游一致——消息可能已写入，客户端收到 10 后可能重试，需要业务幂等（本项目已有 `(topic,msgId)` 去重）。

---

## 3. 测试

- `flush_timeout_only_applies_to_sync_mode`（server）：ASYNC 不触发、边界 4999/5001、threshold=0 关闭。
- `sync_flushes_consume_queue_and_index`（store）：SYNC 模式追加后 `sync()`，断言 CQ 文件 ≥20 字节、IndexFile 存在且非空。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 152 passed / 0 failed
```

---

## 4. 与上游的剩余差距（G3 内）

| 项 | 状态 | 计划 |
|---|---|---|
| ASYNC 周期与 `flushLeastPages` | 1000ms 全量 fsync，可配 `--flush-interval-ms` | M7 改为 500ms + 脏页阈值 |
| 组提交（`GroupCommitService`） | 无，SYNC 每请求一次 fsync | M7 |
| `FLUSH_SLAVE_TIMEOUT(12)` | 无（`--sync-replicate` 走 quorum ack 帧计数） | M4 与 quorum 重做 |
| kill -9 掉电级验证 | 未做（需要真实客户端/容器；当前无 JDK/无 Docker） | 待容器恢复后补脚本 |
| 刷盘超时指标 | 无 | M7 加入 `/metrics` |

---

## 5. 下一步

- R576：M1.2 checkpoint/abort + 启动末段回退（G4），目标 1M 消息启动 < 2s。
- 或先补 kill -9 验收脚本（依赖 WSL 内的客户端；可用 Rust 原生 Tcp 客户端脚本，不必 JDK）。
