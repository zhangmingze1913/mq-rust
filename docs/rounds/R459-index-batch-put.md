# R459 · IndexFile 批量 put，header 每批写一次

> 日期：2026-12-02  
> 结果：新增 `IndexFile::put_many`；批量路径一次锁、一次 header 写；新增单测，测试数 135。

---

## 1. 变更

- `put` 拆出 `put_entry` 与 `write_index_header`；
- 新增 `put_many(entries)`：循环 `put_entry`，最后写一次 header；
- `append_batch` 的批量路径：

```text
register 时跳过 IndexFile（record_indexes=false）
批量收集 (topic#key, physical_offset, timestamp)
一次 index.put_many
```

## 2. 测试

`put_many_reads_back_every_key`：

```text
3 个 key -> len=3, 每个都能查回
last_update=(300,1010)
重新打开 len=3
```

## 3. 验证

```text
workspace: 135 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 单条路径仍 `put` 一次 header；
- 未做 60s/600s；
- IndexFile 满时 `put_many` 中途返回错误，已写入的条目保留（与逐条一致）。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（135 项）
```
