# R656 · 管理命令级 ACL（admin 授权）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G15（ACL 管理面）
> 结果：4.9.8 的 broker 管理命令要求 `admin: true` 账号；非 admin 账号返回 `NO_PERMISSION`。测试 249 → 250。

---

## 1. 背景

R655 兼容了 `plain_acl.yml`，但 `admin: true` 只是绕过 topic/group 权限，**没有**限制管理命令：任何合法签名账号都能删 topic、删除订阅组。4.9.8 中这些命令需要 admin 账号。

## 2. 实现

`crates/mq-broker/src/acl.rs`：

```rust
pub fn is_admin(&self, access_key: &str) -> bool
```

`crates/mq-broker/src/server.rs`（签名校验之后）：

| 请求码 | 命令 | 要求 |
|---|---|---|
| 17 | `UPDATE_AND_CREATE_TOPIC` | admin |
| 215 | `DELETE_TOPIC_IN_BROKER` | admin |
| 200 | `UPDATE_AND_CREATE_SUBSCRIPTIONGROUP` | admin |
| 207 | `DELETE_SUBSCRIPTIONGROUP` | admin |

非 admin 账号 → `NO_PERMISSION(16)` + `admin permission required`；普通收发/拉取不受影响。

## 3. 测试（+1）

`crates/mq-broker/tests/acl_admin.rs`：
1. 用 `plain_acl.yml` 启动 broker（`user-key` 非 admin、`admin-key` admin）；
2. `user-key` 发 215（删除 topic）→ `NO_PERMISSION`，remark 含 `admin permission required`；
3. `admin-key` 发同样请求 → `SUCCESS`；
4. `user-key` 发 `SEND_MESSAGE`（ANY 权限）→ `SUCCESS`，确认普通链路未被误伤。

签名按 4.9.8 方式生成：ext 字段按 key 排序、拼接值后 `rocketmq_signature(secret, values, body)`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 250 passed / 0 failed
```

## 4. 仍存差异

| 项 | 4.9.8 | mq-rust R656 |
|---|---|---|
| admin 命令覆盖 | 全部管理命令（含配置、ACL 文件、清理等） | 4 个核心命令（17/215/200/207） |
| `admin` 字段 | 支持 | ✅ |
| 全局白名单 | 绕过 ACL | ✅（R655） |

## 5. 下一步

- R657：把剩余管理命令（25/26/220/328/329 等）纳入 admin 集合，或 G16 剩余码。
