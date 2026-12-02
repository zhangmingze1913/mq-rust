# R499 · DiskLogStore 写记录串行化（修复 R498 的 skip/vote 丢失）

> 日期：2026-12-03  
> 结果：`DiskLogStore::write_record` 增加写锁，避免 save_vote/append 并发交错破坏长度前缀记录；这是 R498 中 `disk skip record` 与 term 回退的疑似根因。

---

## 1. 根因分析

`DiskLogStore` 的 `save_vote`、`append` 等从多个 Raft 任务并发调用 `write_record`：

```text
OpenOptions::append -> write_all(len) -> write_all(bytes)
```

无锁时两个线程的 `len`/`bytes` 可以交错，读回时 bincode 反序列化失败：

```text
disk skip record at 223
disk skip record at 253
...
```

被跳过的记录可能包含 vote，导致 broker-0 重启后仍是 T1，而集群已是 T5；Raft 消息被 vote 检查忽略，状态停在 1000。

## 2. 修复

```rust
struct DiskLogStore {
    ...
    write_lock: Arc<Mutex<()>>,
}
```

`write_record` 首行加锁，保证长度+负载作为一个整体写入。

## 3. 验证

```text
workspace: 138 项通过
cargo fmt / clippy: 通过
```

## 4. 待验证

- 需重新构建镜像并在 kind 集群重复“删除 broker-0”测试；
- 观察是否仍有 `disk skip record`；
- 观察 broker-0 是否追平 1280、vote 是否保持 T5。

## 5. 边界

- 锁只覆盖单进程写入；
- 未加 fsync，断电仍可能丢尾部；
- 未消除已有损坏日志，需要清理数据目录或截断。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（138 项）
```
