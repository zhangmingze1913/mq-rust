# R476 · writer 内部 encode/write 分段

> 日期：2026-12-02  
> 结果：`append_msgs_batch` 增加编码与 CommitLog 写两段计时，`/raft/state` 暴露 `writer_encode_us`、`writer_write_us`。

---

## 1. 变更

```text
encode_started -> 256 条 msg.encode()
write_started  -> log.append_batch
record_writer_phases
```

Admin 新增：

```json
{"writer_encode_us":0,"writer_write_us":0}
```

## 2. 目的

persist 占 apply 的 28–63%，但尚不清楚是编码还是磁盘写：

- `writer_encode_us` 高 -> 编码/分配；
- `writer_write_us` 高 -> CommitLog 写盘。

## 3. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只统计批量 writer 路径；
- 不含 channel 等待；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```
