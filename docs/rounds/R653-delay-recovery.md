# R653 · 从 `SCHEDULE_TOPIC_XXXX` 恢复延时队列

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G13（延时消息存储）
> 结果：broker 打开 store 时扫描 `SCHEDULE_TOPIC_XXXX` 的持久化副本，重建内存延时队列；`REAL_*`/`DELAY_LEVEL` 属性在恢复时剥离。测试 245 → 246。

---

## 1. 语义

R652 已把延时消息镜像写入 `SCHEDULE_TOPIC_XXXX`（queue = level-1，属性 `REAL_TOPIC/REAL_QUEUE_ID/DELAY_LEVEL`），但重启后内存延时队列为空，未到期消息会丢失投递。4.9.8 重启时由 `ScheduleMessageService` 重新扫描该 topic 继续调度。

## 2. 实现（`crates/mq-broker/src/store.rs`）

`recover_delayed_from_schedule()`：

1. 遍历 `SCHEDULE_TOPIC_XXXX` 的 18 个队列（`0..queue_nums` 截断保护）；
2. 读取每条记录，解析属性：
   - `REAL_TOPIC`（缺失则跳过）、`REAL_QUEUE_ID`、`DELAY_LEVEL`（1..=18）；
   - 其余属性保留，`REAL_*`/`DELAY_LEVEL` 被剥离（消费者不会看到内部字段）；
3. 到期时间 = `store_timestamp + DELAY_LEVEL_SECONDS[level-1] * 1000`（与 4.9.8 由存储时间+level 推算一致）；
4. 以 `msg_id` 去重写入内存延时队列。

调用点：`BrokerStore::open*` 在 `load_admin_meta + repair_cq` 之后自动执行（对迁移工具/测试同样幂等）。

## 3. 测试（+1）

`schedule_topic.rs::delayed_queue_is_recovered_from_the_schedule_topic`：

1. 打开 store，调度一条 10.5s 延时消息（level 4 → queue 3）；
2. 关闭（模拟重启）；
3. 重新打开 → `due_delayed(now + 60s)` 返回 1 条：真实 topic/queue 恢复、body 不变、`REAL_TOPIC` 已剥离、`TAGS` 保留；
4. 恢复前（未到期）`due_delayed(now)` 为空。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 246 passed / 0 failed
```

## 4. 仍存差异

| 项 | 4.9.8 | mq-rust R653 |
|---|---|---|
| 存储 | 只写 schedule topic | 双份（schedule 副本 + 内存队列） |
| 恢复 | 扫描 schedule topic | ✅ 已实现 |
| 取消 | 删除 schedule 消息 | 仅移出内存队列，副本保留 |
| retention | schedule 消息随 retention 清理 | 依赖 store 常规 retention（无专门策略） |

## 5. 下一步

- R654：取消延时消息时使 schedule 副本失效（墓碑/标记），或 G16 剩余码（317/328/329）。
