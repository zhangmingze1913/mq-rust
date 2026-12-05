# R746 · 28 消费侧计数（msgGetTotalNow / getTransferedTps）

> 日期：2026-12-06
> 计划来源：[R745](../rounds/R745-runtime-counters.md) 的后续（消费侧仍为 0）
> 结果：28 的 `msgGetTotalTodayNow` 返回真实拉取总数，`getTransferedTps` 返回 60s 消费窗口 TPS。测试保持 303（扩展现有测试）。

---

## 1. 变更

`server.rs` 28 处理：

- `msgGetTotalTodayNow` = `GET_NUMS` 各 topic 计数之和（进程内累计拉取条数）；
- `getTransferedTps` = `CONSUMED_WINDOW` 裁剪 60s 后的条数 / 60，三段格式。

## 2. 测试（扩展，+0）

`runtime_info_reports_real_counters` 增加：
1. 发送 2 条后拉取 1 条（`maxMsgNums=1`）；
2. 请求 28 → `msgGetTotalTodayNow == "1"`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 303 passed / 0 failed
```

## 3. 边界

| 字段 | 说明 |
|---|---|
| `msgGetTotalTodayNow` | 进程内累计（非"今日"语义） |
| `getTransferedTps` | 60s 窗口近似 |
| `commitLogDiskRatio` | 仍 0.0 |

## 4. 下一步

- R747：终审归档到 303 项；或继续剩余差距的可行性结论。
