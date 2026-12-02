# R484 · 异步 index_log 的重启恢复分析

> 日期：2026-12-03  
> 结果：启动时先回放 commitlog，`append_internal` 会重建 `msg_index`；因此异步队列丢失的尾部元数据在重启后可由 commitlog 回放补齐。

---

## 1. 代码路径

`BrokerStore::open_sharded_with_group_segment_opts`：

```text
1. 读 index_log -> msg_index（684）
2. 读 offset_log/retry/half/delay
3. 回放 commitlog records（759）
   -> store.append_internal(msg, false)
   -> register_message(record_indexes=true)
   -> msg_index.insert(...)
```

## 2. 结论

- 异步 index_log 未落盘的尾部，在重启时由 commitlog 回放重新插入 `msg_index`；
- 查询能力不依赖 index_log 的完整性；
- index_log 主要减少启动回放成本/保留历史 id，丢失尾部不会导致 `message_by_id` 永久缺失；
- 仍需验证回放与异步线程的并发窗口。

## 3. 后续

- 增加“异步写后立即重启，message_by_id 仍可查”的集成测试；
- 确认回放顺序与 index_log 加载不会互相覆盖；
- 有界队列回压实测。

## 4. 质量门禁

```text
workspace: 136 项通过（代码未变）
```
