# R387 · 任意段内精确回收

> 日期：2026-12-01  
> 结果：`trim_prefix` 统一处理 cutoff 落在任意保留段内的场景（modern + legacy）。

---

## 1. 变更

在整段回收判断后，新增通用分支：

```text
找到 segment[i].base < cutoff < base+len
读该段 [cutoff..end]
删除 0..i 段
写 temp -> first
modern: 后续段按 cutoff+tail_len 重命名
legacy: .N -> .{N-i}
base = cutoff
```

## 2. 测试

新增 `commitlog_partial_trim_third_segment`：

```text
10 条 20B record，64B 段
cutoff=offsets[5]=160（第三段内）
freed=160
scan=5、offsets[5] 可读、offsets[4] 不可读
重启后 scan=5
```

现有单段/首段/第二段/legacy 测试全部通过。

## 3. 验证

```text
mq-store partial_trim: 5 项通过
workspace: 127 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- cutoff 必须落在 record 边界；
- 复制目标段尾部；
- 旧 partial 分支仍保留（新分支优先生效），后续可清理。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（127 项）
```
