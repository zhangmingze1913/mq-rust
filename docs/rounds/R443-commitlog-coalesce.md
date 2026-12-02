# R443 · CommitLog 组提交合并多个 Batch

> 日期：2026-12-02  
> 结果：writer 收到 Batch 后继续排空队列中的 Batch，把多个批次合成一次 `append_batch`，再按原批次大小拆分结果。

---

## 1. 变更

之前：

```text
每个 WriteCmd::Batch -> 一次 append_msgs_batch + 回复
```

现在：

```text
Batch -> 收集最多 64 个连续 Batch
      -> 合并 msgs，一次 append_msgs_batch
      -> 按 lengths 拆分结果，逐个回复
```

遇到非 Batch 命令先缓存，合并写完后再按顺序处理，保持提交顺序。

## 2. 测试

新增 `coalesced_batches_return_per_batch_results`：

```text
batch1=2 条, batch2=1 条
-> 两个 reply 分别 2/1 条
-> physical_offset 严格递增
```

## 3. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只合并连续 Batch，遇到 Job/Sync/Rebuild 即停；
- 单批场景无变化；
- 未做性能压测（环境退化）。
- 未合并 Job 与 Batch。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```
