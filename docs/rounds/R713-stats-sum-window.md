# R713 · 315 `sum` 改为窗口计数（对齐 4.9.8 统计语义）

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 统计保真后续
> 结果：`VIEW_BROKER_STATS_DATA(315)` 的 `sum` 不再用"队列位点差/消费位点绝对值"，而是与 `tps` 相同的 **60 秒窗口计数**。测试 287 → 288。

---

## 1. 问题

- `SEND_NUMS` 旧 `sum` = 各队列 `max-min` 之和（是存量消息数，不是统计周期内发送数）；
- `CONSUME_NUMS` 旧 `sum` = 各消费组位点绝对值之和（不是消费条数，且随位点增长）。

与 4.9.8 `MomentStatsItem` 的"最近一分钟计数"语义不一致。

## 2. 修复

- 315 处理统一计算一次窗口：
  - `SEND_NUMS`：`PRODUCED_WINDOW` 的窗口条数/耗时（按 `statsKey` 过滤 topic）；
  - `CONSUME_NUMS`：遍历 `CONSUMED_WINDOW` 所有 `(group, topic)`，按 `statsKey` 过滤 topic，裁剪 60s 后计数；
- `sum = 窗口条数`，`tps = 条数/60`，`avgpt = 窗口耗时/条数`；
- 非法 `statsName` → `SYSTEM_ERROR`（保持原语义）。

## 3. 测试（+1）

`admin_topics.rs::stats_sum_uses_window_counts`：
1. 发送 2 条 → `SEND_NUMS` 的 `sum == 2`；
2. PULL `maxMsgNums=1` 拉 1 条 → `CONSUME_NUMS` 的 `sum == 1`（此前会是 0/位点值）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 288 passed / 0 failed
```

（期间 `consumer_running_proxy` 出现一次"could not start a broker"端口竞争偶发，单独重跑与全量复跑均通过。）

## 4. 边界

| 项 | 说明 |
|---|---|
| 窗口 | 最近 60 秒 |
| CONSUME_NUMS | 不依赖订阅关系，直接按窗口中的 group/topic 统计 |
| `statsKey` 为空 | 汇总所有 topic |

## 5. 下一步

- R714：309/221–223 可行性结论或最终收尾复核。
