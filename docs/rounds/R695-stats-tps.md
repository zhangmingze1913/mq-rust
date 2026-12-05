# R695 · 315/317 真实 tps 计数（管理响应保真）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（管理响应保真）
> 结果：`VIEW_BROKER_STATS_DATA(315)` 的 `tps` 与 `GET_BROKER_CONSUME_STATS(317)` 的 `consumeTps` 不再固定为 0，而是基于 broker 内的生产/消费计数与运行时长计算。测试 278 → 279。

---

## 1. 实现

- 新增全局计数：
  - `PRODUCED: HashMap<topic, u64>`：SEND 成功后 +1；
  - `CONSUMED: HashMap<(group, topic), u64>`：PULL 返回 `raw.len()` 累加；
  - `STATS_STARTED`：首次统计时开始计时（`uptime` 至少 1s，避免除零）。
- 315：
  - `SEND_NUMS` → `produced_count(topics) / uptime`；
  - `CONSUME_NUMS` → `consumed_count(topics) / uptime`；
  - `avgpt` 仍为 0（未采样本条处理耗时）。
- 317：每个 group/topic 的 `consumeTps = consumed_count(group, topic) / uptime`。

## 2. 测试（+1）

`admin_topics.rs::stats_report_real_tps_after_send_and_pull`：
1. 发送 2 条消息 → 315 `SEND_NUMS` 的 `statsMinute.tps > 0`；
2. PULL 1 条 + `UPDATE_CONSUMER_OFFSET` 注册 group；
3. 317 的 `consumeStatsList` 中该 group 的 `consumeTps > 0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 279 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| tps 口径 | 自 broker 启动以来的平均速率（非 1 分钟滑动窗口） |
| `avgpt` | 仍为 0（未采集单条处理延迟） |
| 重启 | 计数清零（与 4.9.8 的 stats 项类似） |
| 过滤 | 315 的 `statsKey` 为空时汇总全部 topic |

## 4. 下一步

- R696：`avgpt` 采样（发送/拉取耗时），或 P1 的 K8s 3 节点 / 百万级迁移基准。
