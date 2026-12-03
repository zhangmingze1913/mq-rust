# R553 · Raft 日志批量写（一次 open/write/flush）

> 日期：2026-12-03  
> 结果：`DiskLogStore::append` 原先对每个 entry 调用 `write_record`（各自 open/flush）；改为序列化到单个缓冲区后一次写入。

---

## 1. 背景

P0 基线：

```text
rpc_exchange_us=715,284,695
rpc_connect_us=88,427,754
```

exchange 是最大项。一次 Append 最多 32 个 entry，每个 entry 目前：

```text
OpenOptions::open
write len
write payload
flush
```

即 32 次 open/flush，在慢盘上是明显开销。

## 2. 变更

```rust
fn write_records(&self, records: Vec<DiskRecord>) {
    // 序列化所有 frame 到一个 Vec<u8>
    // 加锁后一次 open + write_all + flush
}
```

- `write_record` 保留为单条包装；
- `append` 将一批 entry 转成 `Vec<DiskRecord>` 后一次写；
- 文件锁仍覆盖整批。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 600s `rpc_exchange_us` 是否下降；
- 单次写缓冲区大小（32×payload）对内存的影响；
- 崩溃时部分写入仍由截断逻辑兜底。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
