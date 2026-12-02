# R441 · 批量注册复用 topic 锁

> 日期：2026-12-02  
> 结果：`append_batch` 在批次内缓存 topic 锁，避免每条消息重复 `topics.read()`；600s 结果受环境影响，未判定收益。

---

## 1. 变更

```text
append_batch:
  topic_cache: HashMap<String, Arc<RwLock<TopicState>>>
  register_message(..., cached_topic=Some(lock))
```

`register_message` 新增可选 `cached_topic`，单条路径传 `None`。

## 2. 预期

- 256 条同 topic 批次从 256 次全局 `topics.read()` 降到 1 次；
- 语义不变，offset/queue 逻辑不变。

## 3. 600s

```text
sent=418,560
failed=16,128
received=427,808
p50=96ms
p99=104,281ms
```

环境波动明显（此前同镜像 1.0–1.14M），本轮不能证明收益或回归。

## 4. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 只缓存 topic 查找，不减少 queue/CQ 锁；
- 多 topic 批次会缓存多个锁；
- 需要稳定环境 A/B。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```
