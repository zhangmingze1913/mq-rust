# R490 · 有界队列回压测试

> 日期：2026-12-03  
> 结果：新增 `async_index_log_queue_applies_backpressure`，用 20ms 消费延迟填满队列并验证 `index_log_pending > 0` 后最终归零；测试数 138。

---

## 1. 测试

```text
MQ_INDEX_LOG_DELAY_MS=20
async index_log, 连续 300 个单条批次
  -> pending > 0（队列积压）
  -> 最多等 10s
  -> pending == 0
```

## 2. 意义

- 验证有界 `sync_channel(256)` 会阻塞生产者（回压）；
- 验证 `index_log_pending` 的 +1/-1 计数；
- 覆盖后台消费与队列排空。

## 3. 验证

```text
workspace: 138 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 依赖 `MQ_INDEX_LOG_DELAY_MS` 测试钩子；
- 测试约 6s；
- 与其他异步测试串行（ASYNC_INDEX_TEST_LOCK）。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（138 项）
```
