# R792 · `GET_ALL_SUBSCRIPTIONGROUP_CONFIG(201)` 覆盖测试

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（201 已实现，缺测试）
> 结果：新增测试验证 200 建组后 201 返回 `subscriptionGroupTable`。测试 319 → 320。

---

## 1. 说明

`server.rs` 中 201 的数值分支已存在（R709）：返回
`{"subscriptionGroupTable": {group: {groupName, consumeEnable, ...}}}`。

本轮尝试新增实现时发现重复分支（编译期 `unreachable pattern`），已移除新增块、保留既有实现，仅补测试。

## 2. 测试（+1）

`admin_topics.rs::get_all_subscription_groups_lists_created_group`：
1. `200`（`groupName=sg-201`）创建订阅组；
2. `201` → SUCCESS；
3. `subscriptionGroupTable` 含 `sg-201`。

过程中修正：200 的参数名是 `groupName`（不是 `consumerGroup`）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 320 passed / 0 failed
```

## 3. 下一步

- R793：终审归档到 320 项；或继续请求码覆盖。
