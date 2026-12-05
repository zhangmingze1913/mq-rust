# R654 · 取消延时消息的 schedule 副本墓碑

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G13（延时消息存储）
> 结果：`cancel_delay` 现在持久化墓碑（`schedule_recalled.json`），重启恢复时跳过已取消消息；`schedule_delay` 会清除同 msg_id 的旧墓碑。测试 246 → 247。

---

## 1. 问题

R653 的启动恢复会扫描 `SCHEDULE_TOPIC_XXXX` 的所有副本。R652/R653 的取消只移出内存队列、schedule 副本仍保留，因此 **重启后已取消的延时消息会被复活投递**。

## 2. 实现（`crates/mq-broker/src/store.rs`）

- 新增内存状态 `schedule_recalled: HashSet<msg_id>`，持久化到 `<store-root>/schedule_recalled.json`（与 `retention.json` 同目录）；
- `cancel_delay()`：成功移除时写入墓碑并落盘；
- `schedule_delay()`：若同 msg_id 存在旧墓碑则清除（支持重发/复用）；
- `recover_delayed_from_schedule()`：恢复时跳过墓碑内的 msg_id；
- `BrokerStore::open*` 在 `load_admin_meta` 后调用 `load_schedule_recalled()`。

## 3. 测试（+1）

`recalled_delay_is_not_resurrected_after_restart`：

1. 调度 `recalled-msg` 后立即 `cancel_delay`；
2. 再调度 `kept-msg`；
3. 关闭并重新打开 store；
4. `due_delayed(now+60s)` 只返回 `kept-msg`，被取消的消息不复活。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 247 passed / 0 failed
```

## 4. 仍存差异

| 项 | 4.9.8 | mq-rust R654 |
|---|---|---|
| 取消 | 删除 schedule 消息 | 持久化墓碑（副本保留，恢复时跳过） |
| 存储 | 只写 schedule topic | 双份（schedule 副本 + 内存队列） |
| retention | schedule 消息随 retention 清理 | 墓碑文件独立增长，无清理策略 |

## 5. 下一步

- R655：G16 剩余码（317/328/329），或为墓碑/retention 增加清理策略。
