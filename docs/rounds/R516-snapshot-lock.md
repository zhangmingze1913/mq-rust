# R516 · apply / snapshot / install 共用状态锁

> 日期：2026-12-03  
> 结果：`MessageSM` 新增 `state_lock`，apply、build_snapshot、install_snapshot 串行化，保证 `applied` 与 `total_messages` 在同一时刻捕获。

---

## 1. 问题

R515 中 broker-1 重启后 `total_messages` 比 follower 多 256：快照的 `total_messages` 与 `applied.last_log_id` 不是同一时刻读取。

## 2. 变更

```rust
state_lock: Arc<tokio::sync::Mutex<()>>
```

- `apply`：每个 entry 持锁，更新 applied / messages / total；
- `build_snapshot`：持锁读取 messages、applied、membership、total；
- `install_snapshot`：持锁替换状态。

## 3. 预期

- 快照中 applied 与 total 对应同一状态；
- 重启后重放不会重复计数；
- 代价：apply 与 snapshot 不能并发。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 镜像重启后 broker-1 total 与 follower 完全一致；
- 快照/安装路径无死锁；
- 高频快照下的吞吐影响。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
