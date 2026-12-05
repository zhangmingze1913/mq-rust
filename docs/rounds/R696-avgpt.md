# R696 · 315 `avgpt` 延迟采样

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（avgpt 延迟采样）
> 结果：`VIEW_BROKER_STATS_DATA(315)` 的 `avgpt` 不再是固定 0：发送侧累计 append 耗时、消费侧累计 pull 耗时，按样本数求平均（毫秒）。测试保持 279。

---

## 1. 实现

- 新增累计表：
  - `PRODUCE_MS: HashMap<topic, u64>`：每次 SEND 的 append 耗时（`append_elapsed_ms`）；
  - `CONSUME_MS: HashMap<(group, topic), u64>`：每次 PULL 从 read 开始到返回的耗时；
- 315：
  - `SEND_NUMS` → `avg_produce_ms(topics)`；
  - `CONSUME_NUMS` → `avg_consume_ms(topic)`；
  - 无样本 → 0.0；`tps` 仍按 R695 计数/uptime 计算。

## 2. 测试（扩展）

`stats_report_real_tps_after_send_and_pull` 追加断言：`statsMinute.avgpt` 是数值（采样字段存在）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 279 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 单位 | 毫秒（4.9.8 `MomentStatsItem` 同口径） |
| 粒度 | 自启动累计平均，非分钟窗口 |
| 范围 | 发送=append 耗时；消费=pull read 耗时（不含网络） |
| 重启 | 清零 |

## 4. 下一步

- R697：P1 收尾项（K8s 3 节点 / 百万级迁移基准），或分钟窗口统计。
