# R732 · ACL 热加载验证

> 日期：2026-12-06
> 计划来源：[R728](../rounds/R728-acl-codes.md) 后续（热加载是 50/51/53 的实际生效路径）
> 结果：新增测试证明 broker 在运行中重载 `plain_acl.yml`：新加的 admin 账号在 `--acl-reload-ms` 内生效并能调用 52。测试 296 → 297。

---

## 1. 机制回顾

`main.rs`：当 `--acl-file` 存在时启动重载线程，每 `--acl-reload-ms`（最小 500ms）重新 `AclPolicy::load(path)` 并替换 `acl_policy`。因此 50/51/53 的"文件驱动"说明成立：改文件即可生效。

## 2. 测试（+1）

`acl_hot_reload.rs::acl_file_is_hot_reloaded`：
1. 以仅含 `user-key` 的 `plain_acl.yml` + `--acl-reload-ms 500` 启动 broker；
2. `user-key` 调用 52 → `NO_PERMISSION`（非 admin）；
3. 重写 acl 文件加入 `admin-key`（admin: true）；
4. 轮询最多 10s，`admin-key` 调用 52 → `SUCCESS`，返回账号数组。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 297 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 粒度 | 整个策略替换（非增量） |
| 失败 | 文件解析失败时保留旧策略（仅日志） |
| 延迟 | 最坏一个 `acl-reload-ms`（最小 500ms） |

## 4. 下一步

- R733：终审归档到 297 项，或继续其它热加载/边界项。
