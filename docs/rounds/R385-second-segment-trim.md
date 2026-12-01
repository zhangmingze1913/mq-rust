# R385 · 第二段内精确回收（modern 布局）

> 日期：2026-12-01  
> 结果：`trim_prefix` 在丢弃首段后、cutoff 落在下一段内时，复制该段尾部并重命名后续段，物理偏移保持。

---

## 1. 变更

modern 布局分支：

```text
drop_count > 0 且 cutoff 落在第一个保留段内:
    read [cutoff-first_base .. end]
    remove dropped files
    write trimmed first -> commitlog
    rename later segments with new absolute bases
    base = cutoff
```

`freed = cutoff - old_base`。

## 2. 测试

新增 `commitlog_partial_trim_second_segment`（modern `open_dir`）：

```text
10 条 20B record，64B 段
offsets[3]=96 落在第二段
trim_prefix(96)
freed=96
scan=7
offsets[3] 可读，offsets[0..2] 不可读
重启后 scan=7
```

现有单段/首段测试仍通过。

## 3. 验证

```text
mq-store partial_trim: 3 项通过
workspace: 125 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- legacy 文件名布局仍走整段回收；
- cutoff 必须落在 record 边界；
- 复制首保留段尾部。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（125 项）
```
