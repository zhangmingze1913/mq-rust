# R514 · 快照 body 携带 total_messages

> 日期：2026-12-03  
> 结果：openraft 快照 body 从 `Vec<MessageCommand>` 改为 `SnapshotBody { messages, total_messages }`；安装快照时恢复 total，旧 Vec 格式仍兼容。

---

## 1. 问题

R513 修复了 `build_snapshot` 用 `total_hint`，但 openraft 传给 follower 的 snapshot body 仍只是 `Vec<MessageCommand>`：

- follower `install_snapshot` 只能拿到 tail 1000；
- `total_hint` 被置为 1000，累计总数丢失。

## 2. 变更

```rust
struct SnapshotBody {
    messages: Vec<MessageCommand>,
    total_messages: usize,
}
```

- `build_snapshot`：body 序列化为 `SnapshotBody`；
- `install_snapshot`：
  - 优先解析 `SnapshotBody`，恢复 `messages` + `total_messages`；
  - 失败则回退旧 `Vec<MessageCommand>`，total 取 `restored.len()`；
- `total_hint = max(total, restored.len())`。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 旧 follower 仍能安装新格式（解析失败回退 Vec）；
- 新 follower 安装旧格式时 total 会低估（无法避免）；
- 未实测跨版本。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
