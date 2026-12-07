# R906 · append 模块拆分 + lazy 启动集成测试

> 日期：2026-12-07
> 目标项：6）结构重组、3）集成测试
> 结果：append/register/CQ 写入方法外移到 `store/append.rs`；新增 lazy 启动集成测试；测试 334→**335**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/append.rs`（535 行） | `append`、`append_batch`、`append_restored`、`append_internal`、`register_message`、`append_cq_batch`、`append_cq` |
| `store/mod.rs` | 构造/恢复/保留/事务/延时等其余逻辑 |
| 可见性 | 私有方法改 `pub(super)` 供父模块调用 |

## 2. 集成测试（`crates/mq-broker/tests/store_lazy_startup.rs`）

1. 正常 `open` 写入 5 条并关闭；
2. `open_lazy(dir, 4, 1)` 打开；
3. `read` 从 CQ 懒加载后返回 5 条且顺序正确；
4. `message_by_id` 触发按需 id 索引构建并命中 body。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 335 passed / 0 failed
docs/check-docs → tests=335, round=R906
```

## 4. 下一步

- R907：采集 **release 构建** 的整体指标（docs/42 增加 release 段），并与 debug/RocketMQ 对照；
- 继续拆 recovery/事务路径（可选）。
