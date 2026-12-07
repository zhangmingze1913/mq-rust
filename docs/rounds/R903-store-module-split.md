# R903 · 代码结构重组：拆分 broker store 模块

> 日期：2026-12-07
> 目标项：6）代码结构重新组织
> 结果：`store.rs`（5,701 行）拆为 `store/` 模块树：`mod.rs` 4,347 行 + 测试 3 个文件 + 索引键辅助；纯结构调整，**333 项测试与 fmt/clippy 全部通过**。

---

## 1. 拆分结果

```text
crates/mq-broker/src/store/
├── mod.rs                        4,347 行   （BrokerStore 与生产代码）
├── index_keys.rs                    36 行   （index key 提取 / 容量常量）
├── tests.rs                      1,218 行   （主测试模块）
├── lite_subscription_tests.rs       62 行   （lite 订阅测试）
└── lazy_rocketmq_cq_tests.rs        39 行   （lazy rocketmq CQ 测试）
```

- `lib.rs` 的 `pub mod store;` 不变，对外路径不变；
- 测试模块改为 `#[cfg(test)] mod <name>;` 子模块，`use super::*` 访问父模块私有项；
- 抽出 `index_keys::{for_each_index_key, index_keys, index_capacity}`，以 `pub(super)` 暴露。

## 2. 重构原则

1. **零行为变更**：只移动代码、不改逻辑；测试数量保持 333；
2. **先拆测试**：测试约占原文件 23%，独立后生产代码更聚焦；
3. **纯函数先行**：`index_keys` 无状态、依赖单一，最先外移；
4. 后续可按同样方式继续拆 `append` / `read` / `recovery` 的 `impl BrokerStore` 块。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 333 passed / 0 failed
docs/check-docs → tests=333, round=R903
```

过程中修正两处：拆分脚本的模块括号匹配（三个测试模块）、`use super::*` 重复导入（clippy unused import）。

## 4. 下一步

- R904：继续按方法域拆 `impl BrokerStore`（append / read / 索引写入 / 恢复），并保持每步 333 项回归。
