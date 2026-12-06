# R759 · ACL 热加载保留运行时账号（sidecar 重放）

> 日期：2026-12-06
> 计划来源：[R758](../rounds/R758-acl-persist.md) 的边界（热加载后 sidecar 不重放）
> 结果：acl 文件加载与热加载统一走 `load_with_runtime`，每次重载后把 `acl-runtime.json` 的账号重新合并。测试 307 → 308。

---

## 1. 实现

- `acl.rs`：`AclPolicy::load_with_runtime(path, runtime)` = `load(path)` + 合并 sidecar（解析失败告警）；
- `main.rs`：
  - 启动改用 `load_with_runtime`；
  - 热加载线程也改用它（sidecar 路径在启动时确定）；
  - 删除 R758 在 serve 前单独的 `load_runtime_acl` 调用（避免重复合并）；
- `server.rs`：移除 `load_runtime_acl`（合并逻辑收敛到 acl.rs），保留 `save_runtime_acl`。

## 2. 测试（+1）

`acl_hot_reload.rs::runtime_accounts_survive_acl_reload`：
1. acl 文件仅 admin-key，`--acl-reload-ms 500` 启动；
2. 50 新增 `runtime-key` → 52 通过；
3. 重写 acl 文件（新增 user-key），等待 1.5s（至少一次重载）；
4. `runtime-key` 再调 52 → 仍为 SUCCESS。

附带修复：`trace_topic.rs` 的测试辅助函数与 R715 的 admin_topics 一样，在重试时目录被删导致偶发 "No such file or directory"；每次重试前 `create_dir_all`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 308 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 合并方向 | sidecar 覆盖 acl 文件中的同名账号 |
| 删除 | acl 文件删除某账号后，sidecar 若仍有该账号会将其恢复（sidecar 优先） |
| 手动清空 | 删除 `acl-runtime.json` 即回到纯文件策略 |

## 4. 下一步

- R760：终审归档到 308 项；或继续其它边界/管理码保真。
