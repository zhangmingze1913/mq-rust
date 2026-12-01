# R361 · CQ mmap 写入回退（性能负结果）

> 日期：2026-12-01  
> 结果：R360 的 CQ `MmapMut` 写入在 60s 压测中严重退化；已回退到 `write_all` 路径。

---

## 1. 现象

R360 镜像 60s：

```text
sent=62,208
failed=768
p50=4,891ms
p99=20,617ms
```

对照 R357 60s：

```text
sent=428,032
failed=2,048
p50=45ms
p99=1,096ms
```

## 2. 原因

文件按 `position+CQ_ENTRY_LEN` 增长，映射长度随每次追加变化：

```text
map.len() < needed  -> 每次 append 都 MmapMut::map_mut + munmap
```

每条消息一次 mmap/munmap，导致严重抖动。预分配到整段又会破坏恢复时 entries 的判定（R360 初版失败的根因）。

## 3. 处理

```text
git checkout 395df6b -- crates/mq-store/src/lib.rs
```

CQ 恢复 `file.write_all` + 失效映射路径；R360 文档保留为负结果记录。

## 4. 验证

```text
mq-store: 18 项通过
workspace: 120 项通过（回退后待全量）
```

## 5. 后续

- 若要 mmap 写，需要独立 entries 计数文件或固定预分配 + 元数据；
- 当前性能优先，保留 write 路径。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
