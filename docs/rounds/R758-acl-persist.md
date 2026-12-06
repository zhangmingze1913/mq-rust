# R758 · ACL 运行时变更持久化（acl-runtime.json）

> 日期：2026-12-06
> 计划来源：[R755](../rounds/R755-acl-runtime.md) 的边界（运行时增删仅内存）
> 结果：50/51 的账号变更写入 `<store root>/acl-runtime.json`，启动时合并到 acl 文件之上。测试保持 307（扩展现有测试）。

---

## 1. 实现

- `acl.rs`：`AclAccount`/`AclPermission` 增加 `Clone` + `Serialize`；新增 `runtime_snapshot()`、`merge_accounts()`；
- `server.rs`：
  - `pub fn load_runtime_acl(root, &RwLock<AclPolicy>)`：读取 sidecar 并合并（解析失败告警）；
  - `save_runtime_acl(root, policy)`：50/51 变更后全量写；
- `main.rs`：构建 config 后、serve 前调用 `load_runtime_acl`。

## 2. 测试（扩展，+0）

`acl_runtime_updates.rs::acl_runtime_account_updates_take_effect` 增加：
1. 50 新增 `temp-key` → 立即可用（52）；
2. **重启**同一 store → `temp-key` 仍可用（sidecar 恢复）；
3. 51 删除 → 立即被拒；
4. **再次重启** → 仍被拒（删除也持久化）。

过程中修正：首版测试顺序把"删除"放在重启断言之前，导致期望自相矛盾；调整为"新增→重启→删除→重启"。

## 3. 验证

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 307 passed / 0 failed
```

## 4. 边界

| 项 | 说明 |
|---|---|
| 文件 | `<store root>/acl-runtime.json`（全量账号） |
| 与 acl 文件 | sidecar 覆盖同名账号；acl 热加载（R732）重载文件后 sidecar 不自动重放（仅启动时合并） |
| 格式 | JSON 数组，字段与 acl 文件一致 |

## 5. 下一步

- R759：终审归档到 307 项；或处理"热加载 vs 运行时变更"的合并语义。
