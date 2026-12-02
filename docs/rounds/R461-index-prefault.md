# R461 · IndexFile 启动预取，冷启动首批不再超时

> 日期：2026-12-02  
> 结果：打开 IndexFile 时预取 header+slot 区；冷启动 20s 从 `sent=0` 恢复到 `sent=103,936 failed=0`，index 仅 0.63s。

---

## 1. 变更

`IndexFile::open_with_capacity` 在返回前：

```text
Unix:    madvise(slot 区, MADV_WILLNEED)
Windows: 每 4KB touch 一次 slot 区
```

范围是 `HEADER + slot_count*SLOT_LEN`（默认约 20MB），不含顺序增长的 entry 区。

## 2. 冷启动 20s

```text
sent=103,936
failed=0
received=103,936
p50=123ms
p99=1,056ms
```

```json
{"apply_batches":406,"apply_messages":103936,
 "index_us":625420,"persist_us":3547827,"register_us":964190,
 "apply_micros":5649976}
```

- 对比 R460 冷启动：512 条 index 用 8.7s、`sent=0`；
- 现在 103,936 条 index 仅 0.63s，约 6µs/条；
- 首批写入不再阻塞 apply。

## 3. 判断

- 冷启动缺页问题缓解；
- 预取只覆盖 slot 区，entry 区顺序增长，缺页少；
- 未测 420MB 全量预取的启动成本。

## 4. 验证

```text
workspace: 135 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 启动时多一次约 20MB 的读；
- Unix `madvise` 是建议，不保证全部驻留；
- 未做 600s。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（135 项）
```
