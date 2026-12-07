# R914 · replica/订阅路径拆分 + 订阅集成测试

> 日期：2026-12-07
> 目标项：6）结构重组、3）集成测试
> 结果：复制与订阅/消费注册表外移到 `store/replica.rs`（133 行）与 `store/subscriptions.rs`（208 行）；新增订阅集成测试；测试 336→**337**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/replica.rs` | `set_replica_writer`、`add_replica`、`replay_to`、`acked_replicas`、`replica_position`、`replica_acked`、`broadcast_replica`、`set_sync_replicate/flush`、`sync_flush`、`set_replica_quorum`、`set_cq_segment_entries` |
| `store/subscriptions.rs` | `register_subscription`、`subscription`、`remove_subscription`、`sync_lite_subscription`、`lite_subscriptions`、`register_consumer_model`、`is_broadcast_consumer`、`register_consumer(_addr)`、`consumer_addr`、`register_producer`、`producer_table/clients/addr`、`unregister_client`、`consumer_ids` |
| `store/mod.rs` | 保留构造/恢复/保留策略/读取/偏移等 |

私有方法 `replay_to`/`broadcast_replica` 改为 `pub(super)`。

## 2. 集成测试

`crates/mq-broker/tests/store_subscriptions.rs`：

- 订阅注册/查询/移除；
- 消费模式切换（BROADCASTING/CLUSTERING）；
- 消费者地址注册与查询；
- 生产者注册、地址与客户端列表。

## 3. 过程问题

再次遇到移动块末尾带 `op_count` 文档注释导致 `E0584`，已移回 `mod.rs`（与 R913 相同陷阱，后续拆分需检查块尾注释）。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 337 passed / 0 failed
docs/check-docs → tests=337, round=R914
```

## 5. 下一步

- R915：拆分读取/偏移路径（`read_from_cq`、`read`、`max_offset`、`offset_by_timestamp` 等）；
- 补一个"重启后延时消息仍可取回"的恢复类集成测试。
