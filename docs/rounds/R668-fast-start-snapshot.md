# R668 · 快速启动：checkpoint 快照跳过全量回放（G4）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G4（快速启动）
> 结果：`checkpoint()` 现在先把内存消息写成 `snapshot.bin`；store 打开时若快照与 commitlog 字节数一致，直接从快照恢复、**跳过 commitlog 回放**。测试 262 → 264。

---

## 1. 机制

- `checkpoint()`：先写 `snapshot.bin`，再写 `checkpoint.json`（含 `commitlog_bytes`）；
- `snapshot.bin` 格式：`MQSN1` + u32 条数 + 每条 `u32 len + StoredMessage::encode()`；
- 打开 store（`open*`）时：
  1. 读 `checkpoint.json` 的 `commitlog_bytes` 与当前 commitlog 总字节比较；
  2. 一致 → 读快照、逐条 `append_internal(msg,false)`，**跳过** `records` 回放；
  3. 不一致（checkpoint 后有新写入，或文件被截断/修复）→ 回退全量回放；
- `restored_from_snapshot()` 暴露本次启动是否走了快照路径（供测试/运维观测）。

## 2. 测试（+2）

`crates/mq-broker/tests/store_snapshot.rs`：

1. `checkpoint_snapshot_skips_commitlog_replay`：写 3 条 → `checkpoint()`（断言 `snapshot.bin`/`checkpoint.json` 存在）→ 重开 → `restored_from_snapshot()==true` 且读回 3 条；
2. `snapshot_is_ignored_after_the_commitlog_grows`：checkpoint 后再写 1 条 → 重开 → `restored_from_snapshot()==false`，回放读到 3 条。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 264 passed / 0 failed
```

## 3. 仍存差距

| 项 | 说明 |
|---|---|
| 触发时机 | 快照只在显式 `checkpoint()`（管理面 `/checkpoint` 或代码）时写；非定期 |
| 写放大 | 快照包含全部消息，写盘成本与数据量成正比；百万级需分片/压缩 |
| 崩溃恢复 | 非优雅关闭没有快照 → 仍走回放（正确性不受影响） |
| 性能数字 | 未做"1M 消息启动 <2s"基准测试 |

## 4. 下一步

- R669：百万级启动基准（写快照前后对比），或 G19 多节点部署验证。
