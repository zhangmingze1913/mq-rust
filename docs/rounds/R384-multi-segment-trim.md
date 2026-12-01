# R384 · 多段场景首段精确回收

> 日期：2026-12-01  
> 结果：`trim_prefix` 的段内回收扩展到“首段 + 后续段”场景；后续段保持原绝对文件名。

---

## 1. 变更

```text
drop_count == 0 && cutoff 落在首段内:
    copy first[cutoff..end] -> new first
    base = cutoff
    reopen_segments()
```

后续段名仍按绝对 offset 命名，`base + first_len` 恰好等于下一段旧起点，因此无需重命名。

## 2. 测试

新增 `commitlog_partial_trim_first_of_many_segments`：

```text
10 条 20B record，64B 段（每段 2 条）
trim_prefix(offsets[1])
scan=9
offsets[1] 可读
重启后 scan=9
```

R383 单段测试仍通过。

## 3. 验证

```text
mq-store partial_trim: 2 项通过
workspace: 124 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- cutoff 落在第二段及之后仍整段回收；
- 复制首段尾部；
- 多段重命名未覆盖。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（124 项）
```
