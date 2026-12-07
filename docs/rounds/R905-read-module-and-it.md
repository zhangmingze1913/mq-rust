# R905 · 结构重组（read 模块）+ 跨模块集成测试

> 日期：2026-12-07
> 目标项：6）代码结构重新组织、3）集成测试
> 结果：读路径 10 个方法外移到 `store/read.rs`；新增 `tests/store_read_path.rs` 跨模块集成测试（append→read→按 ID/键查询→重启恢复）；测试 333→**334**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/mod.rs` | 生产代码主模块（去掉读路径后 ~3,400 行） |
| `store/read.rs` | `ensure_lazy_id_index`、`message_by_id/meta`、`query_by_key/time`、`lazy_scan_messages`、`message_by_physical`、`cq_path` 等 10 个方法 |
| 说明 | 方法用 `pub(super)` 暴露给父模块；字段访问沿用 `store` 子模块可见性 |

## 2. 集成测试（`crates/mq-broker/tests/store_read_path.rs`）

覆盖链路：

1. `append` 单条 + `append_batch` 三条；
2. `read(topic, 0, 0, 10)` 返回 4 条且顺序/ID 正确；
3. `message_by_id` 按 ID 取回 body；
4. `query_by_key` 按 KEYS 属性命中（验证 index file 写入）；
5. 关闭后 `BrokerStore::open` 重开，再次读取仍为 4 条（验证 commitlog 重放）。

## 3. 过程修正

- 外移方法在原模块内是私有 `fn`，父模块调用报 `E0624` → 改为 `pub(super) fn`；
- 集成测试里 `assert_eq!(x, true)` 触发 clippy → 改 `assert!(x)`。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 334 passed / 0 failed
docs/check-docs → tests=334, round=R905
```

## 5. 下一步

- R906：继续拆 append/register 与恢复路径；补充 `--lazy-startup` 下的集成测试（重启 + 按 ID 查询触发懒索引）。
