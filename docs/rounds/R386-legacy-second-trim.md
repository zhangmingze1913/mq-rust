# R386 · legacy 布局第二段精确回收

> 日期：2026-12-01  
> 结果：`trim_prefix` 的段内回收也覆盖 legacy 文件名布局（`commitlog.N`）。

---

## 1. 变更

legacy 分支在丢弃整段后、cutoff 落在第一个保留段内时：

```text
读 first[cutoff..end]
删除 dropped .N
写 temp -> commitlog
把后续 .N 重命名为 .{N-drop_count}
base = cutoff
```

## 2. 测试

新增 `commitlog_partial_trim_legacy_second_segment`：

```text
open_with_segment(64B)
10 条 20B record
trim_prefix(offsets[3]=96)
scan=7、offsets[3] 可读、重启后 scan=7
```

## 3. 验证

```text
mq-store partial_trim: 4 项通过
workspace: 126 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- cutoff 跨多段仍整段回收；
- 只处理第一个保留段；
- 复制段尾。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（126 项）
```
