# R703 · 周期 checkpoint（`--checkpoint-interval-secs`）

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 建议 3（lazy 周期 checkpoint）
> 结果：broker 新增 `--checkpoint-interval-secs N`（默认 0=关闭），后台按间隔写 `checkpoint.json` + `snapshot.bin`；lazy 模式下显式忽略并告警（无内存消息，写快照会得到空数据）。测试 280 → 281。

---

## 1. 实现

`crates/mq-broker/src/main.rs`：

```text
--checkpoint-interval-secs N   # 默认 0
```

- N > 0 且**非 lazy**：tokio 后台任务每 N 秒调用 `store.checkpoint()`（快照 + 元数据），失败仅告警；
- N > 0 且 `--lazy-startup`：打印警告并跳过（lazy 下 `messages` 为空，快照无意义）；
- 优雅关闭时原有的 "snapshot persisted on shutdown" 行为不变。

## 2. 测试（+1）

`checkpoint_interval.rs::periodic_checkpoint_writes_metadata`：
1. 以 `--checkpoint-interval-secs 1` 启动 broker；
2. 最多等 15s 轮询 `checkpoint.json`；
3. 断言文件存在、含 `messages`/`commitlog_bytes`，且 `snapshot.bin` 已写。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 281 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 快照代价 | 每次 checkpoint 重写全量快照（R675 已测：不优于回放） |
| lazy | 明确忽略，避免空快照 |
| 默认 | 关闭（0），保持原有行为 |
| 用途 | 运维可周期落 checkpoint 元数据/快照，便于审计与手动恢复 |

## 4. 下一步

- R704：G21–G23 说明性收尾（吞吐/长跑边界），或最终复核与 1.0 状态更新。
