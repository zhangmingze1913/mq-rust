# R566 · 拆开 msg_index / physical_index 写锁并预留容量

> 日期：2026-12-04  
> 结果：两个 HashMap 不再同时持锁；每批插入前 `reserve(out.len())`。未改变索引语义。

---

## 1. 背景

180s 数据：

```text
index_maps_us=55s
index_map_lock_us=?
index_msg_map_us=0.9s
index_physical_map_us=1.2s
```

锁等待是主要嫌疑；旧实现同时持有两个写锁。

## 2. 变更

旧：

```rust
let mut msg_index = self.msg_index.write();
let mut physical_index = self.physical_index.write();
for msg { insert both }
```

新：

```rust
{
    let mut msg_index = self.msg_index.write();
    msg_index.reserve(out.len());
    for msg { insert msg }
}
{
    let mut physical_index = self.physical_index.write();
    physical_index.reserve(out.len());
    for msg { insert physical }
}
```

- 两个锁不再同时持有；
- reserve 减少扩容次数；
- 查询路径不变。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 180s `index_map_lock_us` 是否下降；
- 600s 固定 CPU 的 failed/p99；
- 锁拆分是否引入可见性窗口（两次插入之间查询可能只看到一处）。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
