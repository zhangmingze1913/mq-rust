# R770 · `TRIGGER_DELETE_FILES(27)` 实现

> 日期：2026-12-06
> 计划来源：管理码覆盖复核（27 未实现）
> 结果：27 触发一次保留/清理（`trim_commitlogs`），返回释放字节数；加入 admin 门禁。测试 313 → 314。

---

## 1. 实现

- `protocol`：`TRIGGER_DELETE_FILES = 27`；
- `server` 27 处理：调用 `store.trim_commitlogs()`，remark `triggered file cleanup, released N bytes`；
- `ADMIN_COMMANDS` 扩到 18 项（27 需 admin，与删除类操作一致）。

## 2. 测试（+1）

`admin_topics.rs::trigger_delete_files_runs_cleanup`：
1. 发送 2 条；
2. 请求 27 → SUCCESS 且 remark 含 `released`；
3. 随后 PULL 仍能读到消息（清理只裁剪过期段，不影响新消息）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 314 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 语义 | 立即执行保留/清理，非强制删除全部 |
| 权限 | 需 admin（ACL 启用时） |
| 返回 | 释放字节数 |

## 4. 下一步

- R771：终审归档到 314 项；或继续其余管理码（如 323 半消息重查）。
