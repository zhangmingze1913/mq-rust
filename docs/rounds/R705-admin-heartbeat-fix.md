# R705 · 审计修正：admin 门禁误拦 HEART_BEAT(34)

> 日期：2026-12-05
> 计划来源：[36-最终验收审计](../36-最终验收审计.md) 建议的"管理命令覆盖审计"
> 结果：对照 4.9.8 `RequestCode` 审计发现——R691 把 **34（HEART_BEAT）** 误列为 `GET_BROKER_CONFIG` 并加入 admin 门禁，而 4.9.8 的 `GET_BROKER_CONFIG` 是 **26**。已把列表中的 34 改为 26，并新增测试确保心跳不被 admin 门禁拦截。测试保持 281。

---

## 1. 发现

| 项 | 4.9.8 定义 | 我们的错误 |
|---|---|---|
| 34 | `HEART_BEAT`（生产者/消费者心跳，**必须**对普通账号开放） | R691 误当作 `GET_BROKER_CONFIG` 纳入 admin 门禁 |
| 26 | `GET_BROKER_CONFIG`（管理命令） | 未被门禁覆盖 |

影响：启用 `plain_acl.yml` 后，非 admin 客户端的心跳会被 `NO_PERMISSION` 拒绝，导致客户端掉线/重连。该 bug 在无 ACL 的默认测试中不会暴露。

## 2. 修复

`ADMIN_COMMANDS`：

```diff
- 34,  // GET_BROKER_CONFIG
+ 26,  // GET_BROKER_CONFIG
```

（`GET_BROKER_CONFIG(26)` 与 `GET_BROKER_RUNTIME_INFO(28)` 的响应已在更早轮次实现。）

## 3. 测试（扩展）

`acl_admin.rs`：
- `user-key` 发送 `HEART_BEAT(34)` → **SUCCESS**（不再被 admin 门禁拦截）；
- 管理码断言由 34 改为 **26** → `NO_PERMISSION`；
- 220/315/328 仍为 `NO_PERMISSION`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 281 passed / 0 failed
```

## 4. 教训/后续

- 管理码必须逐项对照 4.9.8 `RequestCode.java`，不能凭记忆；
- R706 可继续做剩余管理码覆盖审计（202/203/204/208/43/46/306/308 等）并补响应。

## 5. 文档

- [35-阶段复核](../35-阶段复核-G清单与1.0路线.md) G15 更新："admin 门禁 10 个码（26 而非 34）"；
- README / CHANGELOG 记录该修正。
