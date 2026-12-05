# R664 · Store abort 标记与 checkpoint 元数据（G4）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G4（checkpoint/abort）
> 结果：新增 fail-stop `abort()`（写 `abort.json`、阻断后续写入、重启后保持）与 `checkpoint()`（优雅关闭时记录消息量/commitlog 字节/topic 数）。测试 258 → 260。

---

## 1. 背景

G4 指出：store 没有 checkpoint/abort，启动全量回放且缺"崩溃边界"。RocketMQ 4.9.8 在严重错误时写 abort 标记并停止写入，运维确认后清理再启动。

## 2. 实现（`crates/mq-broker/src/store.rs`）

**abort（fail-stop）**

- `abort(reason)`：记录原因、置 `aborted` 标志、写 `<root>/abort.json`（`{reason, at}`）、`tracing::error!`；
- `append/append_internal`：aborted 时返回 `MqError::Store("store is aborted: <reason>")`；
- `open*`：启动时读取 `abort.json` → 保持 aborted（拒绝写入），日志提示；
- `clear_abort()`：运维恢复入口（移除标记、允许写入）；
- `aborted()` / `abort_reason()` 供管理面/测试查询；
- 内存 store（`BrokerStore::new`，无 root）跳过文件操作。

**checkpoint（元数据）**

- `checkpoint()`：写 `<root>/checkpoint.json`：`{messages, commitlog_bytes, topics, updated_at}`；
- 用于优雅关闭/运维观测；启动仍按现有 recover/rebuild 流程回放（见遗留）。

## 3. 测试（+2）

`crates/mq-broker/tests/store_abort.rs`：

1. `abort_blocks_writes_until_cleared`：写前正常 → `abort` → append 报错含 "aborted" → 重开 store 仍 aborted → `clear_abort` 后可写；
2. `checkpoint_records_counts_for_the_next_start`：写 3 条 → `checkpoint()` → 文件含 `messages=3`、`commitlog_bytes>0`、`topics=1` → 重开可读回 3 条且未 aborted。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 260 passed / 0 failed
```

## 4. 仍存差距

| 项 | 说明 |
|---|---|
| 启动回放 | checkpoint 仅记录统计，未实现"从 checkpoint 跳过旧消息"的快速启动（仍需 O(messages) rebuild） |
| abort 自动触发 | 目前为显式 API，未接入写失败自动 abort |
| 运维入口 | `clear_abort` 尚无 HTTP/CLI 命令（后续可挂到 admin） |

## 5. 下一步

- R665：把 abort/checkpoint 接入 admin（`/abort` 状态与 `/abort/clear`），或实现基于 checkpoint 的快速启动（需要持久化队列索引）。
