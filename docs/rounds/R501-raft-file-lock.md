# R501 · raft.log 单写者文件锁

> 日期：2026-12-03  
> 结果：`DiskLogStore::open` 对 `raft.log.lock` 加排他锁，阻止同一数据目录被两个进程同时打开写入；这是 R498/R500 中 skip/vote 回退的另一候选根因（重启时旧 pod 与新 pod 短暂共用 PVC）。

---

## 1. 变更

- 新增依赖 `fs2 = "0.4"`；
- `DiskLogStore` 增加 `_lock: Arc<File>`；
- 打开时：

```text
lock_path = "<raft.log>.lock"
OpenOptions(create/read/write).open
try_lock_exclusive()
```

- 第二个进程打开同一日志会得到 `WouldBlock`，而不是并发写坏记录；
- 锁文件生命周期与 `DiskLogStore` 相同。

## 2. 目的

R499 只串行化了**同进程**内的 `write_record`；如果 StatefulSet 重启时旧 pod 未完全退出、新 pod 已挂载同一 PVC，仍会跨进程交错写。

## 3. 验证

```text
workspace: 138 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 文件锁语义依赖 OS；NFS 等需确认；
- 旧 pod 若忽略锁错误不会自动退出（当前返回错误，启动失败）；
- 未在 kind 重启场景复验。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（138 项）
```
