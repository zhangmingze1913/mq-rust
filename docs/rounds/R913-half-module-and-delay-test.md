# R913 · half/延时路径拆分 + 延时集成测试

> 日期：2026-12-07
> 目标项：6）结构重组、3）集成测试
> 结果：半消息事务与延时调度方法外移到 `store/half.rs`（395 行）；新增延时/取消集成测试；测试 335→**336**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/half.rs`（395 行） | `prepare_half`、`find_half`、`commit_half`、`rollback_half`、`expire_half`、`pending_half(_count)`、`due_half`、`expire_exhausted`、`schedule_delay`、`recover_delayed_from_schedule`、`cancel_delay`、`due_delayed`、`persist_delay_event`、`persist_half_event`、`is_op_done`、`resume_half`、`mark_checked` |
| `store/mod.rs` | 保留构造、恢复、保留策略、复制、订阅等 |

私有 `persist_*` 改为 `pub(super)`，其余 `pub` 不变。

## 2. 集成测试

`crates/mq-broker/tests/store_delay_half.rs`：

1. `schedule_delay` 投递一条已到期消息；
2. `due_delayed(now)` 返回该消息且 msg_id 匹配；
3. 另投递一条未来消息，`cancel_delay` 首次返回 `Some`、再次返回 `None`。

## 3. 过程问题

- 移动块末尾带上了 `op_count` 的文档注释，导致 `E0584`（doc comment 未附着）；已把注释移回 `mod.rs`。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 336 passed / 0 failed
docs/check-docs → tests=336, round=R913
```

## 5. 下一步

- R914：继续拆复制/订阅路径（`set_replica_*`、`register_subscription` 等）；
- 或按 docs/44 开始"SEND 解析复用"的第一步（无行为变化）。
