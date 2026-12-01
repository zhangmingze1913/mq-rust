# R388 · legacy 任意段回收测试

> 日期：2026-12-01  
> 结果：新增 legacy 布局第三段内回收测试，验证 R387 通用分支在 `.N` 文件上同样成立。

---

## 1. 测试

`commitlog_partial_trim_legacy_third_segment`：

```text
open_with_segment(64B)
10 条 20B record
cutoff=offsets[5]=160（第三段）
freed=160
scan=5
offsets[5] 可读、offsets[4] 不可读
重启后 scan=5
```

## 2. 验证

```text
mq-store partial_trim: 6 项通过
workspace: 128 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍只复制目标段尾部；
- cutoff 必须 record 对齐；
- 未清理旧 partial 分支。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（128 项）
```
