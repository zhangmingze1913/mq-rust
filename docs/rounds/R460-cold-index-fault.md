# R460 · 冷启动 IndexFile 缺页导致首批发送超时

> 日期：2026-12-02  
> 结果：R459 镜像冷启动后首个 5s 压测 `sent=0`，`index_us=8.7M/512 条`；重启预热后 20s `sent=30,720 failed=0`，`index_us=1.1M`。

---

## 1. 冷启动

首次 5s：

```text
sent=0
failed=512
received=64
p50=6,951ms
p99=6,977ms
```

`/raft/state`：

```json
{"apply_batches":2,"apply_messages":512,"index_us":8701880,
 "persist_us":87975,"register_us":588,"apply_micros":8792425}
```

- 512 条消息在 IndexFile 批量写入上花了 **8.7s**；
- apply 被拖住，生产端超时，发送失败。

## 2. 预热后

重启 + 60s 后 20s：

```text
sent=30,720
failed=0
p50=407ms
p99=1,112ms
```

```json
{"index_us":1096382,"persist_us":2952356,"register_us":766433,
 "apply_micros":5273767}
```

- index 约 36µs/条，正常；
- 说明冷启动的 8.7s 是首次触碰 420MB mmap 的缺页/磁盘读，而非 `put_many` 逻辑错误。

## 3. 判断

- R459 批量 put 在热态正常；
- 冷启动首批写入会触发大量随机页缺页，可能超过生产超时；
- 需要在启动时预取 IndexFile（madvise/prefault）或延迟索引写入。

## 4. 后续

- 启动后对 IndexFile 做 `madvise(MADV_WILLNEED)` 或顺序 touch；
- 或首批写入异步化；
- 复测冷启动 20s。

## 5. 质量门禁

```text
workspace: 135 项通过（代码未变）
```
