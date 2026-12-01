# R383 · CommitLog 单段内精确回收

> 日期：2026-12-01  
> 结果：`trim_prefix` 在只有一个段且 cutoff 落在段内时，复制 cutoff 之后的字节生成新段，保留物理偏移。

---

## 1. 变更

```text
if drop_count == 0 && segments.len() == 1 && segment.base < cutoff < end:
    read [cutoff-base .. end]
    write temp -> rename
    base = cutoff
    reopen_segments()
    freed = cutoff-base
```

- 丢弃段首过期字节，而不是等待整段过期；
- 后续记录物理偏移不变（base 同步调整）。

## 2. 测试

新增 `commitlog_partial_trim_single_segment`：

```text
10 条 20B record，4096B 单段
trim_prefix(offsets[6]) -> freed=offsets[6]
read_at(offsets[6]) 仍可读
scan.len=4
重启后 scan.len=4
```

原 `commitlog_trim_prefix_keeps_offsets` 仍通过。

## 3. 验证

```text
mq-store trim: 2 项通过
workspace: 123 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只实现单段；多段仍按整段回收；
- cutoff 必须落在 record 边界；
- 复制期间占用 cutoff 之后的段大小内存。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（123 项）
```
