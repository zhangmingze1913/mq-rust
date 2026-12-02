# R509 · 固化 Raft 重启/快照语义文档

> 日期：2026-12-03  
> 结果：新增 `docs/raft-restart-notes.md`，把 R505–R507 的根因、启动顺序、快照尾部和 `messages` 语义写清楚。

---

## 1. 内容

- 启动顺序：store 回放 commitlog → DiskLogStore → MessageSM 快照 → openraft；
- raft.log 记录格式与 bincode 根因；
- `SNAPSHOT_TAIL_MESSAGES=1000` 与 `base_count`；
- 为什么 broker-1 重启后 `messages=1000` 而 follower=50000；
- 已验证与未处理项。

## 2. 验证

```text
workspace: 140 项通过（文档改动）
```

## 3. 边界

- 文档不改变行为；
- `total_messages` 仍未实现。

## 4. 质量门禁

```text
workspace: 140 项通过
```
