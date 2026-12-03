# R567 · index maps 改用 parking_lot RwLock

> 日期：2026-12-04  
> 结果：`msg_index`/`physical_index` 从 `std::sync::RwLock` 改为 `parking_lot::RwLock`，避免读多写少下写线程长期拿不到锁。

---

## 1. 证据

R566 180s：

```text
index_map_lock_us = 47s / 58s / 108s
index_msg_map_us  = 0.05s
index_physical_us = 0.06s
```

插入极快，时间几乎全在**获取写锁**；消费者按 physical_offset 高频读取，std RwLock 可能让写线程饥饿。

## 2. 变更

- `mq-broker` 增加 `parking_lot = "0.12"`；
- `msg_index` / `physical_index` 类型改为 `parking_lot::RwLock`；
- 读写调用去掉 `.unwrap()`；
- 语义不变，仅替换锁实现。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

注：`mq-tc::three_node_persistent_restart` 首次运行出现已知 flaky（`has to forward request to: None, None`），单独与全量重跑均通过。

## 4. 待验证

- 180s `index_map_lock_us` 是否下降；
- 600s failed/p99；
- parking_lot 是否引入新的公平性/性能问题。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
