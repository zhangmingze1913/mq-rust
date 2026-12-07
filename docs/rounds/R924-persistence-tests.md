# R924 · 偏移/管理元数据持久化集成测试

> 日期：2026-12-08
> 目标项：3）集成测试、5）文档
> 结果：新增两个持久化集成测试（消费位点、主题权限/管理元数据）；测试 339→**341**；docs/43 补全结构重组清单。

---

## 1. 新增测试

| 文件 | 覆盖 |
|---|---|
| `tests/store_offsets.rs` | `update_offset` → 关闭重开 → `query_offset` 保持；未知组 `try_query_offset` 为 None；`consumer_offsets` 数量正确 |
| `tests/store_admin.rs` | `create_topic`/`topic_names`、`set_topic_perm`/`topic_perm`、`create_subscription_group`、重开后保持、`delete_topic` 生效 |

## 2. 文档

- `docs/43-优化结论表.md` §5 结构重组表补充 R923（负结果）与 R924（测试 341）。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 341 passed / 0 failed
docs/check-docs → tests=341, round=R924
```

## 4. 下一步

- R925：跑 quick 回归确认新增测试与 R922 重构后的整体链路；
- 之后进入收尾：更新 docs/36 验收记录、整理 R903–R924 结构重组总结。
