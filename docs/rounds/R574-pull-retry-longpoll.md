# R574 · M1.5：`PULL_RETRY_IMMEDIATELY(20)` 与长轮询参数化

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M1 第 3 项（G6 收口）
> 结果：Tag/SQL92 过滤后无匹配时返回 `PULL_RETRY_IMMEDIATELY(20)`（上游 `NO_MATCHED_MESSAGE`）；长轮询上限从硬编码 1s 改为可配置（默认 15s，`MQ_LONG_POLL_MAX_MS`）；`cargo test` 148 → 150。

---

## 1. 上游语义

| 场景 | 上游 | 之前 mq-rust | 现在 |
|---|---|---|---|
| 队列有消息、订阅过滤后为空 | `NO_MATCHED_MESSAGE` → `PULL_RETRY_IMMEDIATELY(20)` | `PULL_NOT_FOUND(19)`，客户端退避 | `20` |
| 队列无消息（拉到底） | `PULL_NOT_FOUND(19)` | `19` | `19` |
| 命中消息 | `SUCCESS(0)` | `0` | `0` |
| 长轮询挂起时长 | 客户端 `suspendTimeoutMillis`（push 默认 15000），broker `longPollingEnable` 承接 | 强制 `clamp(1, 1000)` | `clamp(1, MQ_LONG_POLL_MAX_MS=15000)` |

依据：4.9.8 `PullMessageProcessor` 的状态映射（`NO_MATCHED_MESSAGE` → `PULL_RETRY_IMMEDIATELY`）、`DefaultMQPushConsumer` 的 `pullTimeDelayMillsWhenException`/`suspendTimeoutMillis` 默认值。

---

## 2. 实现

`crates/mq-broker/src/server.rs`：

- `pull_result_code(raw_len, matched)`：纯函数决定 0/19/20，便于单测。
- `poll_wait_ms(requested, max)` + `long_poll_max_ms()`：上限由 `MQ_LONG_POLL_MAX_MS` 决定（`OnceLock` 缓存），默认 15000；仍对非正值钳到 1。
- 长轮询等待逻辑不变（`store.wait_for_message()` + `timeout`），只放宽上限，避免 1s 轮询放大空转。

**风险与边界**：挂起 15s 会占用一个连接任务；已有 `MQ_MAX_INFLIGHT_SENDS` 背压与连接级并发控制，生产建议配合连接上限；测试可通过环境变量压到 1000 以下保持快速。

---

## 3. 测试

- `pull_result_code_matches_upstream`：`(3,2)→0`、`(3,0)→20`、`(0,0)→19`。
- `long_poll_wait_is_bounded`：15000 保持、超限截断、0/负值取 1、小请求不变。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 150 passed / 0 failed
```

---

## 4. G6 收口状态

| 项 | 状态 |
|---|---|
| 位点查询 `QUERY_NOT_FOUND(22)` | ✅ R571 |
| `PULL_OFFSET_MOVED(21)` + 真实 `minOffset` | ✅ R573 |
| `PULL_RETRY_IMMEDIATELY(20)` | ✅ 本轮 |
| 长轮询上限可配 | ✅ 本轮（默认 15s） |
| `suggestWhichBrokerId` 主从读扩散 | ❌ M4（需要主从位点协议） |

**G6 完成**（除读扩散外），M1 下一项转入 G3 刷盘语义。

---

## 5. 下一步

- R575：M1.1 刷盘语义——`--flush-disk-type sync|async` 显式校验、组提交、`FLUSH_DISK_TIMEOUT` 返回码、CQ/Index fsync；用 kill -9 脚本验证 sync 模式已 ACK 不丢。
