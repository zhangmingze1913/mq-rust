# R740 · migrate-4x 保留原始队列 ID

> 日期：2026-12-06
> 计划来源：[R737](../rounds/R737-gap-recheck.md) 剩余差距 G2（迁移不保留 CQ 布局）
> 结果：`migrate-4x` 在目标 `--queue-nums` 足够时**保留原始 queueId**，导入后的 ConsumeQueue 分布与 4.9.x 源一致；不足时才折叠到可用范围。测试 300 → 301。

---

## 1. 变更

`bin/migrate-4x.rs`：

```rust
let queue_id = if queue_nums > 0 && record.queue_id >= 0 && record.queue_id < queue_nums {
    record.queue_id
} else if queue_nums > 0 {
    record.queue_id.rem_euclid(queue_nums)
} else {
    0
};
```

旧实现总是 `rem_euclid(queue_nums)`，会把 queue 1 折到 queue 0（`--queue-nums 1` 时不可避免，多队列时会破坏原始分布）。

## 2. 测试（+1）

`migrate_4x_preserves_original_queue_ids`：
1. 构造两条记录：queueId 0 / queueId 1；
2. `--queue-nums 2` 导入；
3. 分别读 queue 0 与 queue 1，各 1 条，body 与源一致。

（既有 `migrate_4x_imports_a_commitlog_into_the_store` 用 `--queue-nums 1`，仍折叠到 queue 0，行为不变。）

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 301 passed / 0 failed
```

## 3. 剩余边界

| 项 | 说明 |
|---|---|
| queue 数不足 | 仍需折叠（4.9.x 的 queue 数超出目标时无法无损） |
| CQ 文件本体 | 仍按导入顺序重建，非二进制拷贝 |
| 消费者位点 | 仍从 0 开始（历史位点未迁移） |

## 4. 下一步

- R741：终审归档到 301 项；或继续消费者位点迁移的可行性评估。
