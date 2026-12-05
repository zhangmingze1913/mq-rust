# R652 · 延时消息镜像到 `SCHEDULE_TOPIC_XXXX`

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G13（延时消息存储）
> 结果：延时消息在下发时额外写入 4.9.8 内部主题 `SCHEDULE_TOPIC_XXXX`（queue = delay level-1，属性含 `REAL_TOPIC/REAL_QUEUE_ID/DELAY_LEVEL`），管理工具/迁移可看到与 4.9.8 一致的布局。测试 244 → 245。

---

## 1. 4.9.8 语义

RocketMQ 4.9.8 把延时消息写入内部主题 `SCHEDULE_TOPIC_XXXX`，`queueId = delayLevel - 1`，原 topic/queue 存在属性 `REAL_TOPIC`、`REAL_QUEUE_ID` 中；`ScheduleMessageService` 按 18 级延时（1s/5s/10s/30s/1m/2m/…/2h）扫描并在到期时投递到真实 topic。

## 2. 实现（`crates/mq-broker/src/store.rs`）

- 新增 `SCHEDULE_TOPIC = "SCHEDULE_TOPIC_XXXX"` 与 18 级延时阶梯；
- `schedule_level_for_delay_ms(ms)`：取覆盖该时长的最小 level（上限 18=2h）；
- `schedule_delay()`：
  1. 先写 delay 事件日志（原有行为）；
  2. 复制消息写入 store：`topic = SCHEDULE_TOPIC`、`queue_id = level - 1`，属性追加 `REAL_TOPIC`、`REAL_QUEUE_ID`、`DELAY_LEVEL`；
  3. 原消息继续进入内存延时队列，由调度线程按到期时间投递（投递路径不变）。
- `topic_names()` 因此会包含 `SCHEDULE_TOPIC_XXXX`，4.9.8 管理工具可看到该内部 topic。

## 3. 测试（+1）

`crates/mq-broker/tests/schedule_topic.rs`：
- `schedule_level_for_delay_ms` 边界：1s→1、10.5s→4、7200s→18；
- 调度一条 10.5s 延时消息后，`read(SCHEDULE_TOPIC, 3, 0, 8)` 返回 1 条：body 一致、`queue_id=3`、属性含 `REAL_TOPIC=delay-real-topic`、`REAL_QUEUE_ID=2`、`DELAY_LEVEL=4`；
- `cancel_delay` 后内存队列清理。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 245 passed / 0 failed
```

## 4. 语义差异（重要）

| 项 | 4.9.8 | mq-rust R652 |
|---|---|---|
| 存储 | 只写 `SCHEDULE_TOPIC_XXXX`，调度器从该 topic 读 | 同时写 schedule 副本 + 内存延时队列（**双份存储**） |
| 恢复 | 重启后从 schedule topic 恢复扫描 | 内存队列不恢复；schedule 副本仅用于观察/迁移 |
| 投递 | `ScheduleMessageService` 按 level 扫描 | 现有调度线程按绝对到期时间投递 |
| 取消 | 删除 schedule 消息 | 仅从内存队列移除；schedule 副本保留（历史） |

## 5. 下一步

- R653：从 `SCHEDULE_TOPIC_XXXX` 恢复延时队列（启动时扫描未到期消息），或 G16 剩余码（317/328/329）。
