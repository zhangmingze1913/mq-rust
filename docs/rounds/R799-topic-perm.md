# R799 · 主题权限位与 `ADD_WRITE_PERM_OF_BROKER(327)`

> 日期：2026-12-06
> 计划来源：请求码覆盖复核（327 未实现；主题 perm 此前硬编码 6）
> 结果：支持 per-topic perm（4 只读 / 6 读写），只读主题拒绝写入，327 升级为可写。测试 323 → 324。

---

## 1. 实现

- `store`：`topic_perms: RwLock<HashMap<String,u8>>`，默认 6；`topic_perm()`/`set_topic_perm()`；`delete_topic` 同步清理；
- `protocol`：`ADD_WRITE_PERM_OF_BROKER = 327`；
- `17`：从 ext/body 读取 `perm`（默认 6）并保存；
- `21/22`：`perm` 来自存储而非硬编码；
- 写入路径：对 10/310/320 在 ACL 检查之外独立校验 `perm & 2`，只读主题返回 `NO_PERMISSION "topic ... is read-only"`；
- `327`：`perm & 2 == 0` 时置为 `perm | 2`，返回 ext `addTopicCount`（1 或 0）。

## 2. 测试（+1）

`topic_perm.rs::read_only_topic_rejects_writes_until_write_perm_is_added`：
1. 17 创建 `perm-topic`，`perm=4`；
2. 发送 → `NO_PERMISSION`；
3. 21 → `perm == 4`；
4. 327 → SUCCESS、`addTopicCount=1`；
5. 发送 → SUCCESS；21 → `perm == 6`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 324 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 持久化 | perm 仅内存（重启回到默认 6），文档记录 |
| 写入校验 | 与 ACL 解耦，无 ACL 文件时也生效 |
| 327 对未知主题 | `addTopicCount=0` |

## 4. 下一步

- R800：终审归档到 324 项；或把 perm 写入快照。
