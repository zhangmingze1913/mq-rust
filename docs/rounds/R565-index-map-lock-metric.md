# R565 · 新增 `index_map_lock_us`：index_maps 的等待时间

> 日期：2026-12-04  
> 结果：180s 数据中 `index_maps_us=55s`，但 `index_msg_map_us=0.9s` + `index_physical_map_us=1.2s`，说明大部分时间不在插入本身；新增锁等待计时以确认。

---

## 1. 数据（180s，async，pinned）

broker-1：

```text
index_maps_us        = 55,531,612
index_msg_map_us     =    892,517
index_physical_map_us=  1,158,108
```

插入合计约 2s，`index_maps_us` 55s，差距 53s。

## 2. 假设

`maps_us` 从 `maps_started` 开始，包含：

```rust
self.msg_index.write().unwrap();
self.physical_index.write().unwrap();
```

若消费者/查询持有读锁，写锁获取会等待，时间被记入 `index_maps_us`。

## 3. 变更

```text
INDEX_MAP_LOCK_US  记录两个写锁获取的累计等待
```

`/raft/state` 新增：

```json
{"index_map_lock_us":123}
```

## 4. 用途

- 若 `index_map_lock_us` 接近 `index_maps_us` → 锁竞争；
- 下一步可拆分锁/分片/改用无锁结构；
- 若仍很小 → 调度/内存/分配器问题。

## 5. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```
