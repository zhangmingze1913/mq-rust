# R445 · 批量注册按 shard 合并 dedup 插入

> 日期：2026-12-02  
> 结果：`append_batch` 不再每条消息单独锁 dedup，而是在注册后按 shard 分组、一次锁批量插入。

---

## 1. 变更

- `register_message` 新增 `record_dedup: bool`；
- 批量路径传 `false`，单条路径传 `true`；
- `append_batch` 注册完成后：

```text
for msg in out: dedup_groups[shard].push((topic,msg_id),(queue,offset))
for (shard, entries): dedup[shard].lock().insert all
```

## 2. 影响

- 256 条批次 dedup 锁从 256 次降到最多 shard 数（默认 16）；
- 同一批次内重复 msg_id 仍是后者覆盖；
- dedup 在 CQ 批量写入前完成，行为不变。

## 3. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只优化批量路径；
- 未做性能压测（环境退化）；
- dedup 仍无上限，长跑内存另议。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```
