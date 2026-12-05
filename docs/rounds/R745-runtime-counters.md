# R745 · 28 GET_BROKER_RUNTIME_INFO 真实计数

> 日期：2026-12-06
> 计划来源：管理码保真（R726 官方 MQAdmin 已能读 28，但数值恒为 0）
> 结果：28 返回真实总消息数、最早消息时间与当前 put TPS 窗口；其余字段保持占位。测试 302 → 303。

---

## 1. 变更

`server.rs` 的 28 处理：

- `msgPutTotalTodayNow` = 各 topic/queue 的 `max_offset - min_offset` 之和；
- `earliestMessageTimeStamp` = 各队列 `earliest_store_time` 的最小正值（无消息时回退当前时间）；
- `putTps` = 60s 窗口发送量 / 60，格式化为 `a.aa b.bb c.cc`（4.9.8 三窗口格式占位）。

## 2. 测试（+1）

`admin_topics.rs::runtime_info_reports_real_counters`：
1. 发送 2 条；
2. 请求 28；
3. `msgPutTotalTodayNow == "2"`；
4. `earliestMessageTimeStamp` 可解析且 > 0；
5. `putTps` 为 3 段。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 303 passed / 0 failed
```

## 3. 边界

| 字段 | 说明 |
|---|---|
| `msgPutTotalTodayNow` | 当前 store 中的消息总数（非"今日"语义） |
| `msgGetTotal*` | 仍为 0（未统计消费总量） |
| `commitLogDiskRatio` | 仍为 0.0 |

## 4. 下一步

- R746：终审归档到 303 项，或补充 28 的消费侧统计。
