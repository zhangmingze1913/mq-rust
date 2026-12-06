# R800 · 主题权限持久化 + suggest 测试去抖

> 日期：2026-12-06
> 计划来源：R799 的"perm 仅内存"边界；以及 R799 门禁中 `suggest_broker` 的偶发
> 结果：perm 写入 `topic_perms.json` 并在启动时恢复；`suggest_broker` 追上判定的偶发用有限重试消除。测试 324 → 325。

---

## 1. perm 持久化

- `set_topic_perm` 写穿到 `root/topic_perms.json`（key → u8）；
- 启动时 `load_topic_perms()`（在 `load_retention` 之后）恢复；
- 快照/恢复均容错（缺失或损坏时保持默认 6）。

测试（+1）：`topic_perm.rs::topic_permission_survives_restart`：
1. 首次启动创建 `perm-topic`（perm=4），停止；
2. 同目录重启；
3. 发送 → `NO_PERMISSION`；21 → `perm == 4`。

## 2. `suggest_broker` 去抖

全量并行时 `pull(offset=max)` 的 `suggestWhichBrokerId` 偶发为 1（单独运行 6/6 通过）。测试改为最多 10 次、每次间隔 20ms 重试，直到为 0。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 325 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 持久化位置 | `root/topic_perms.json`（与 admin/retention 同目录） |
| 载入时机 | 每次 open 一次 |
| 损坏文件 | 忽略，回默认值 |

## 4. 下一步

- R801：终审归档到 325 项；或继续请求码/边界。
