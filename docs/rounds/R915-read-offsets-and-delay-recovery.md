# R915 · 读取/偏移路径拆分 + 延时恢复集成测试

> 日期：2026-12-08
> 目标项：6）结构重组、3）集成测试
> 结果：读取与偏移方法外移（`read.rs` 追加 249 行、新增 `offsets.rs` 91 行）；新增"延时消息重启后仍可取回"测试；测试 337→**338**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/read.rs`（追加） | `read_from_cq`、`read`、`max_offset`、`find_by_msg_id`、`next_retry_times`、`min_offset`、`offset_by_timestamp`、`earliest_store_time`、`find_by_physical` |
| `store/offsets.rs`（新增 91 行） | `all_consumer_offsets`、`consumer_progress`、`query_offset`、`try_query_offset`、`offset_groups`、`consumer_offsets`、`consumer_clients` |
| `store/mod.rs` | 保留构造/恢复/保留策略/管理元数据/主题权限等 |

`read_from_cq` 改为 `pub(super)`。

## 2. 集成测试

`crates/mq-broker/tests/store_delay_recovery.rs`：

1. 打开 store，`schedule_delay` 投递一条已到期消息；
2. 关闭并重新 `open`（触发 `recover_delayed_from_schedule`）；
3. `due_delayed(now)` 仍返回该消息且 msg_id 一致。

## 3. 过程问题

第三次遇到**块尾文档注释**（`all_consumer_offsets` 的注释）被移入上一模块导致 `E0584`；已把注释移到 `offsets.rs` 对应函数前。后续拆分需先检查块尾注释归属。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 338 passed / 0 failed
docs/check-docs → tests=338, round=R915
```

## 5. 下一步

- R916：拆分管理/元数据路径（topic 权限、管理元数据、订阅组管理）；
- 补"半消息事务重启恢复"集成测试；
- 继续推进目标项 5 的文档更新。
