# R513 · 快照 total 使用累计值（修复重启缩水）

> 日期：2026-12-03  
> 结果：用新 `dump_log` 检查 raft.log，发现 `Append 0..214`、无 `Purge`；`raft.snapshot` 的 `total_messages=6120`、`applied.index=214`，说明快照把“重放后的尾部 6120”当成累计总数写回。已改为使用 `total_hint`。

---

## 1. 证据

raft.log：

```text
Append index=0 term=0
...
Append index=213 term=1
Vote term=3
Append index=214 term=3
```

- 无 Purge；
- 214 条 Append 都在。

raft.snapshot：

```json
{"applied":{"leader_id":{"term":3,"node_id":1},"index":214},
 "total_messages":6120,
 "messages":[...1000]}
```

- 快照 applied 已到 214；
- total 却只有 6120（= 重启后尾部 1000 + 20 批 × 256）；
- 之前 broker-1 实际有 54,272 条。

## 2. 根因

`build_snapshot`：

```rust
let total = all.len();
```

`all` 只是**当前内存尾部**（重启后 1000 + 重放 20 批），不是累计总数。快照写回后，下次重启就从 6120 开始，越重启越小。

## 3. 修复

```rust
let total = self.total_hint.load(...).max(all.len());
```

`total_hint` 在快照加载时初始化为快照 total，在 apply 时累加，不再被尾部长度覆盖。

## 4. 新增工具

- `mq_raft::inspect_log(path)`：只读输出 Append/Purge/Truncate/Vote；
- `cargo run -p mq-raft --example dump_log -- <raft.log>`。

## 5. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 6. 待验证

- 重建镜像，重启后 `total_messages` 不应缩水；
- follower 安装快照仍只拿到 tail Vec，total 会低估（后续把 total 放进 snapshot body/meta）。

## 7. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
