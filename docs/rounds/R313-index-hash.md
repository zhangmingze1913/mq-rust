# R313 · IndexFile 哈希对齐 RocketMQ

> 日期：2026-11-30  
> 结果：IndexFile 从 CRC32C 改为 RocketMQ `UtilAll.hash` 等价的 Java `String.hashCode`（31 进制 UTF-16），slot 使用 `abs(hash) % slot_count`。

---

## 1. 算法

```rust
fn rocketmq_hash(key: &str) -> i32 {
    key.encode_utf16()
        .fold(0i32, |hash, unit| hash.wrapping_mul(31).wrapping_add(unit as i32))
}

fn slot_for_hash(hash: i32, slot_count: u32) -> u64 {
    i64::from(hash).unsigned_abs() % u64::from(slot_count)
}
```

- entry 的 key_hash 存 `hash as u32`；
- 查询按同槽链遍历并比较 `hash as u32`。

## 2. 测试

新增 `rocketmq_hash_matches_java_string_hash`：

```text
hello -> 99,162,322
""    -> 0
slot(99,162,322, 5,000,000) -> 4,162,322
slot(-1, 5,000,000) -> 1
```

现有 IndexFile key/time 测试全部通过。

```text
workspace: 114 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍假设 RocketMQ 使用 `abs(hash) % slot_count`；若上游实现不同，槽位可能不同；
- UTF-16 code unit 处理与 Java 一致，但未做跨语言文件互操作验证；
- 旧 CRC32C 索引文件不会自动重建。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（114 项）
```
