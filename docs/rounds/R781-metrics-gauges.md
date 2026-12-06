# R781 · 指标补充：KV/ACL 计数 gauge

> 日期：2026-12-06
> 计划来源：可观测性缺口（R724/R728 引入 KV 与 ACL 状态，但 `/metrics` 无对应指标）
> 结果：`/metrics` 新增 `mq_broker_kv_entries` 与 `mq_broker_acl_accounts` 两个 gauge，随 5s 统计循环刷新。测试 315 → 316。

---

## 1. 实现

- `metrics.rs`：`kv_entries`、`acl_accounts` 两个 AtomicU64 字段与对应 HELP/TYPE/值输出；
- `server.rs`：`pub fn broker_kv_count() -> u64`；
- `acl.rs`：`pub fn account_count(&self) -> usize`；
- `main.rs`：统计循环中每 5s 更新两个 gauge（ACL 无策略时为 0）。

## 2. 测试（+1）

`metrics_gauges.rs::metrics_expose_kv_and_acl_gauges`：
1. 启动 broker（含 metrics 端口）；
2. `PUT_KV_CONFIG(100)` 写一条；
3. 等待 6s（统计循环周期）；
4. 抓取 `/metrics` → 含 `mq_broker_kv_entries 1` 与 `mq_broker_acl_accounts 0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 316 passed / 0 failed
```

## 3. 边界

| 指标 | 说明 |
|---|---|
| `kv_entries` | 进程内 KV 表条目数（含持久化恢复的） |
| `acl_accounts` | ACL 文件 + 运行时账号的合并结果 |
| 刷新 | 5s（统计循环） |

## 4. 下一步

- R782：终审归档到 316 项；或继续可观测性/边界。
