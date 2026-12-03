# R515 · R513/R514 复验：total 不再大幅缩水，仅多 256

> 日期：2026-12-03  
> 结果：新镜像重启后 broker-1 `total_messages=29696`，broker-2/3 为 29440；差距从 R512 的 26,880 降到 256（一个批次）。

---

## 1. 复验

写入：

```text
sent=29,440 failed=0
三副本 messages=29440 total_messages=29440 last_applied=116
```

重启后：

```text
broker-1: messages=1256  total_messages=29696 apply_batches=1 last_applied=117
broker-2: messages=29440 total_messages=29440 last_applied=117
broker-3: messages=29440 total_messages=29440 last_applied=117
```

## 2. 结论

- R513（快照 total 用 total_hint）与 R514（body 携带 total）生效；
- 不再从 54,272 掉到 27,392；
- 仅 broker-1 多算 256 条（一个批次）。

## 3. 剩余问题

broker-1 重启后 apply 了 1 个批次（256 条），而快照 total 已包含该批次：

- 快照 `total_messages` 与 `applied.last_log_id` 不是同一时刻捕获；
- 可能出现“快照 total 已含 entry N，但 applied 仍是 N-1”，重启重放 N 后重复计数。

## 4. 后续

- 快照构建时在同一锁内读取 `applied` 与 `total`；
- 或 total 由 `applied.index` × 批次推断，不单独计数；
- 增加“重启 total 完全一致”的集成测试。

## 5. 质量门禁

```text
workspace: 140 项通过（代码未变）
```
