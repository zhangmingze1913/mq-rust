# R916 · 管理/元数据模块拆分 + 半消息事务恢复测试

> 日期：2026-12-08
> 目标项：6）结构重组、3）集成测试
> 结果：管理/元数据方法外移到 `store/admin.rs`（244 行）；新增半消息事务重启恢复测试；测试 338→**339**。

---

## 1. 结构重组

| 文件 | 内容 |
|---|---|
| `store/admin.rs`（244 行） | `topic_names`、`subscription_groups`、`create/delete_subscription_group`、`admin_meta_path/persist/load`、`topic_perm/set_topic_perm`、`topic_perms_path/persist/load`、`create_topic`、`delete_topic`、`subscriptions`、`groups_subscribed_to`、`subscriptions_for_group`、`update_offset` |
| `store/mod.rs` | 保留构造、恢复、保留策略、同步、统计等 |

私有 helper（`admin_meta_path`、`persist_admin_meta`、`topic_perms_path`、`persist_topic_perms`、`load_topic_perms`）改为 `pub(super)`。

## 2. 集成测试

`crates/mq-broker/tests/store_half_recovery.rs`：

1. `prepare_half` 写入半消息；
2. `find_half` 命中；
3. 关闭并重开（恢复 HALF topic）；
4. `find_half` 仍命中、body 一致；
5. `commit_half` 返回原始消息并清空半消息。

## 3. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 339 passed / 0 failed
docs/check-docs → tests=339, round=R916
```

## 4. 下一步

- R917：继续拆 `server.rs`（协议路由表/响应编码等可独立部分），或暂停拆分转向 release 下 p999 归因；
- 更新 docs/43（加入结构重组与测试数量变化）。
