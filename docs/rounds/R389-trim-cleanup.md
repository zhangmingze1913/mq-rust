# R389 · 清理 trim_prefix 冗余分支

> 日期：2026-12-01  
> 结果：R387 的通用段内回收分支已覆盖所有 cutoff 落在段内的情况，删除旧的首段/第二段专用分支。

---

## 1. 变更

`trim_prefix` 只剩：

```text
计算 drop_count
通用：找到 cutoff 所在段 -> 截取尾部 + 重命名后续
否则：整段丢弃 + 重命名剩余
```

删除约 100 行重复的 modern/legacy 专用 partial 逻辑。

## 2. 验证

```text
mq-store partial_trim: 6 项通过
workspace: 128 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 行为不变；
- 仅代码清理；
- 未新增测试。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（128 项）
```
