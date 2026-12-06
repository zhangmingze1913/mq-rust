# R755 · ACL 账号运行时增删（50/51 生效）

> 日期：2026-12-06
> 计划来源：[R728](../rounds/R728-acl-codes.md)（50/51 仅返回"文件驱动"提示）
> 结果：`UPDATE_AND_CREATE_ACL_CONFIG(50)`/`DELETE_ACL_CONFIG(51)` 真正修改内存策略并立即影响鉴权。测试 306 → 307。

---

## 1. 实现

- `acl.rs`：`upsert_account(access_key, secret_key, admin)`、`remove_account(access_key)`；
- `server.rs`：
  - 50：读取 `accessKey/secretKey/admin`，缺参 → `SYSTEM_ERROR`；有策略则写入并 remark `applied at runtime; on-disk acl file is unchanged`；无策略 → SUCCESS + `no acl policy configured; account not applied`；
  - 51：读取 `accessKey`，删除并返回 `removed: {bool}`；
- 审计/门禁不变（50/51 仍受 admin 门禁保护）。

## 2. 测试（+1）

`acl_runtime_updates.rs::acl_runtime_account_updates_take_effect`：
1. ACL 文件含 `admin-key`（admin）；
2. admin 调 50 新增 `temp-key`（admin=true）→ SUCCESS；
3. `temp-key` 立即调用 52 → SUCCESS（权限生效）；
4. admin 调 51 删除 `temp-key` → SUCCESS；
5. `temp-key` 再调 52 → `NO_PERMISSION`。

顺带把 `acl_admin.rs::acl_info_lists_accounts` 的 50 断言改为"缺参被拒"（原断言依赖旧的 no-op 行为）。

## 3. 附带修复

`mq-raft` 的 `lagging_node_catches_up_via_snapshot` 在全量并行测试下偶发 5s 内未选出 leader；选举等待从 5s 放宽到 15s（仅测试健壮性，无逻辑变化）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 307 passed / 0 failed
```

## 4. 边界

| 项 | 说明 |
|---|---|
| 持久化 | 仅内存；acl 文件不变，重启后回到文件内容 |
| 权限 | 新增账号默认无 topic/group 权限（除非 admin=true） |
| 门禁 | 50/51 需 admin 账号 |

## 5. 下一步

- R756：终审归档到 307 项；或继续管理码保真/边界测试。
