# R728 · ACL 管理码：50/51/52/53

> 日期：2026-12-06
> 计划来源：管理码覆盖审计（ACL 段）
> 结果：`GET_BROKER_CLUSTER_ACL_INFO(52)` 返回当前 ACL 账号与全局白名单；`UPDATE_AND_CREATE_ACL_CONFIG(50)`、`DELETE_ACL_CONFIG(51)`、`UPDATE_GLOBAL_WHITE_ADDRS_CONFIG(53)` 明确"由 acl 文件驱动"并返回 SUCCESS。测试 293 → 294。

---

## 1. 实现

- `protocol`：新增 50/51/52/53 常量；
- `acl.rs`：`AclPolicy::describe()` → `{globalWhiteRemoteAddresses, accounts: [{accessKey, admin, permissions}]}`；
- `server`：
  - 52 返回 describe()（无 ACL 时返回 `{accounts: []}`）；加入 admin 门禁（数组 17）；
  - 50/51/53 返回 SUCCESS + remark "ACL changes/global white addresses are applied from the configured acl file"，避免假装运行时生效。

## 2. 测试（+1）

`acl_admin.rs::acl_info_lists_accounts`：
1. 以 `plain_acl.yml`（user-key/admin-key）启动 broker；
2. admin 账号调用 52 → 返回账号列表包含两个 accessKey；
3. 调用 50 → SUCCESS 且 remark 含 "acl file"。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 294 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 52 | 只读视图，返回账号/白名单/权限数量 |
| 50/51/53 | 不在运行时修改策略；修改 acl 文件后由热加载生效 |
| 权限 | 52 需 admin 账号 |

## 4. 下一步

- R729：审计更新到 294 项，或继续其余配置段管理码。
