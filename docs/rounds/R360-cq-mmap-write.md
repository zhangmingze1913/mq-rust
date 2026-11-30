# R360 · ConsumeQueue mmap 写入

> 日期：2026-12-01  
> 结果：CQ 追加从 `file.write_all` 改为 `MmapMut` 写入，写入后不再丢弃映射；`sync` 先 flush map 再 `sync_data`。

---

## 1. 变更

- `maps: Vec<Option<MmapMut>>`；
- `append` / `append_batch`：
  - 按 `position+CQ_ENTRY_LEN` 精确扩展文件长度；
  - 映射不足时重建 `MmapMut`；
  - 直接写映射，不再 `maps[segment]=None`；
- `sync`：`map.flush()` + `file.sync_data()`。

> 初版曾把 segment 预分配到 300k 条（6MB），导致恢复时按文件长度误判 entries；已改为按实际写入位置增长，`mq-store`/`mq-broker` 测试恢复通过。

## 2. 验证

```text
mq-store: 18 项通过
mq-broker lib: 55 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- CQ 仍无独立 fsync 调用点；flush 由 `sync` 触发；
- 映射重建按需增长，极端轮转需验证；
- 未做 Kiri 性能复测。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
