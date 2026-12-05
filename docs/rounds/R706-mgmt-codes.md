# R706 · 管理码补全：25/43/306/308（覆盖审计续）

> 日期：2026-12-05
> 计划来源：[R705 教训](../rounds/R705-admin-heartbeat-fix.md)（管理码逐项对照 4.9.8）
> 结果：新增 `UPDATE_BROKER_CONFIG(25)`、`GET_ALL_CONSUMER_OFFSET(43)`、`CLEAN_EXPIRED_CONSUMEQUEUE(306)`、`QUERY_CORRECTION_OFFSET(308)` 的响应；202/203/204 已有实现（数字分支），未重复添加。测试 281 → 282。

---

## 1. 覆盖审计结果（对照 4.9.8 `RequestCode.java`）

| 码 | 名称 | 处理 |
|---|---|---|
| 25 | UPDATE_BROKER_CONFIG | ✅ 本轮：返回 SUCCESS + "accepted at runtime"（不改磁盘配置，如实说明） |
| 43 | GET_ALL_CONSUMER_OFFSET | ✅ 本轮：`{group: {"topic@queue": offset}}` JSON |
| 202 | GET_TOPIC_STATS_INFO | 已有数字分支（返回 offsetTable） |
| 203 | GET_CONSUMER_CONNECTION_LIST | 已有数字分支 |
| 204 | GET_PRODUCER_CONNECTION_LIST | 已有数字分支 |
| 208 | GET_CONSUME_STATS | 已有命名分支 |
| 306 | CLEAN_EXPIRED_CONSUMEQUEUE | ✅ 本轮：`trim_commitlogs()` + released bytes |
| 308 | QUERY_CORRECTION_OFFSET | ✅ 本轮：`{"offset":0}` |
| 46 | CHECK_CLIENT_CONFIG | 已有 |

- 25/306 属于会改变状态的命令，加入 `ADMIN_COMMANDS`（数组长度 12）；
- 43/308 为只读，保持开放。

## 2. 测试（+1）

`admin_topics.rs::management_codes_added_by_r706_respond`：
1. `25` → SUCCESS 且 remark 含 "accepted"；
2. 写一个消费位点后 `43` → JSON `mgmt-group["mgmt-topic@0"] == 7`；
3. `306` → SUCCESS；
4. `308` → SUCCESS 且 body `offset == 0`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 282 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 25 | 仅运行时接受，不持久化，不修改正在使用的配置 |
| 43 | 仅已注册 offset 的 group |
| 306 | 复用 commitlog 裁剪语义（不重建 CQ） |
| 202 | 现有实现返回 offsetTable，并非 4.9.8 的 put/get 统计（后续可细化） |

## 4. 下一步

- R707：202 的 put/get 统计保真，或继续逐项审计剩余管理码（200 段/300 段）。
