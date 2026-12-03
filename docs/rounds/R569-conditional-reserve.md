# R569 · 仅在容量不足时 reserve 索引表

> 日期：2026-12-04  
> 结果：`msg_index`/`physical_index` 不再每批调用 `reserve(out.len())`，只在剩余容量不足时按 2× 预留。

---

## 1. 背景

R568：

```text
lock_us ≈ 1–3s
insert_us < 0.1s
maps_us ≈ 9–11s
```

`maps_us` 仍大于 lock+insert，差值可能来自每批 `reserve` 的检查/扩容。

## 2. 变更

```rust
if map.capacity().saturating_sub(map.len()) < out.len() {
    map.reserve(out.len().saturating_mul(2));
}
```

- 容量足够时零操作；
- 不足时一次预留 2×，减少频繁扩容；
- 两个索引表都按此处理。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 180s `maps_us` 是否下降；
- 固定 CPU 600s failed/p99；
- 高水位下 2× 预留的内存占用。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
