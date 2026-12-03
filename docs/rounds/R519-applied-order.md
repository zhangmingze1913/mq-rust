# R519 · persist_applied 移到处理完成之后

> 日期：2026-12-03  
> 结果：R518 复验 broker-1 `total_messages=42496`，比 follower 少 256（一个批次）；原因是 `persist_applied` 在累加 total 之前写盘。已移到 entry 处理完成后。

---

## 1. 复验

重启前：

```text
三副本 total_messages=42752 last_applied=168
```

重启后：

```text
broker-1: messages=1024 total_messages=42496 apply_batches=4
broker-2/3: messages=42752 total_messages=42752
```

差距 256 = 一个批次。

## 2. 根因

apply 循环：

```rust
*self.applied.write() = Some(entry.log_id);
self.persist_applied(Some(entry.log_id), false); // 此时 total 还未累加
... apply command, total_hint += n ...
```

`raft.applied` 记录的 total 总是**上一条** entry 的累计值：

- applied 文件说 169；
- total 只到 168 批；
- 重启时 `max(snapshot.total, applied.total)` 少一批。

## 3. 修复

把 `persist_applied` 移到 entry 处理完成、responder 回复之后：

```rust
if let Some(responder) = responder { responder.send(response); }
self.persist_applied(Some(entry.log_id), false);
```

这样 `{applied,total}` 对应同一条 entry。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 新镜像重启后 broker-1 total 应为 42752；
- 500ms 节流仍可能造成最后一小段滞后（正常停止时最后一次写可能未落盘）；
- 如需强一致，退出前强制 persist。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
