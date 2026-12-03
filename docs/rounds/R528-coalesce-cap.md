# R528 · CommitWriter 批量上限改为按消息数

> 日期：2026-12-03  
> 结果：`WriteCmd::Batch` 合并从“最多 64 个批次”改为“最多 64 个批次且总消息 < 4096”，避免 256×64=16k 条一次性编码/追加造成长尾。

---

## 1. 背景

R527 600s：

```text
writer_recv_us=11–14s
p99=301s
```

`run_commit_writer` 对 Batch 的合并只限制批次数：

```rust
while batches.len() < 64 { ... }
```

FullLink 每批 256 条，最坏一次合并 16,384 条：

- 一次性 encode 16k 条；
- 一次性 `append_batch`；
- 所有 reply 等全部完成才发送；
- 长尾直接传到 `writer_recv` 和 p99。

## 2. 变更

```rust
let mut total_msgs = batches[0].0.len();
while batches.len() < 64 && total_msgs < 4096 {
    ... total_msgs += msgs.len();
}
```

单次合并最多约 4096 条，兼顾组提交与尾延迟。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 600s p99 是否下降；
- 吞吐是否因批次数减少而下降；
- 4096 是否合适，可后续做 1024/2048/8192 对比。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
