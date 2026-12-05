# R691 · 管理命令 admin 覆盖扩展（G15）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（管理命令 admin 全覆盖）
> 结果：`ADMIN_COMMANDS` 由 4 个扩到 10 个（34/220/305/315/317/328 加入），非 admin 账号访问这些管理命令一律 `NO_PERMISSION`。测试保持 276。

---

## 1. 变更

`crates/mq-broker/src/server.rs`：

```text
17  UPDATE_AND_CREATE_TOPIC
215 DELETE_TOPIC_IN_BROKER
200 UPDATE_AND_CREATE_SUBSCRIPTIONGROUP
207 DELETE_SUBSCRIPTIONGROUP
34  GET_BROKER_CONFIG          ← 新增
220 RESET_CONSUMER_CLIENT_OFFSET ← 新增
305 GET_CONSUMER_STATUS        ← 新增
315 VIEW_BROKER_STATS_DATA     ← 新增
317 GET_BROKER_CONSUME_STATS   ← 新增
328 GET_ALL_PRODUCER_INFO      ← 新增
```

语义：这些命令会修改消费位点或暴露 broker/消费组内部信息，统一要求 4.9.8 `plain_acl.yml` 中 `admin: true` 的账号；普通生产/消费请求不受影响。

## 2. 测试（扩展）

`acl_admin.rs::admin_commands_require_an_admin_account` 追加：
- 非 admin 调用 34/220/315/328 → `NO_PERMISSION` + `admin permission required`；
- 原有 215 拒绝/允许、普通 `SEND_MESSAGE` 放行的断言不变。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 276 passed / 0 failed
```

## 3. 仍存差距

- 305/315/317 的**返回内容**仍是简化实现（317 consumeTps=0、315 tps/avgpt=0）；
- 307（GET_CONSUMER_RUNNING_INFO）仍为降级响应，未做真代理；
- 更多只读管理命令（21/22/23/224 等）按 RocketMQ 语义不需要 admin，保持开放。

## 4. 下一步

- R692：307 真代理（请求关联表）或 120 轮阶段小结与 G 清单再复核。
