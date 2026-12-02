# R502 · raft.log 单写者锁测试

> 日期：2026-12-03  
> 结果：新增 `second_open_of_same_log_is_rejected`，验证同一 raft.log 第二次打开失败、drop 后可重新打开；测试数 139。

---

## 1. 测试

```text
first  = DiskLogStore::open(path)  -> Ok
second = DiskLogStore::open(path)  -> Err（持有锁）
drop(first)
third  = DiskLogStore::open(path)  -> Ok（锁释放）
```

## 2. 意义

- 验证 R501 的排他文件锁；
- 覆盖 StatefulSet 重启时旧/新 pod 同时打开同一 PVC 的场景；
- 不依赖 K8s。

## 3. 验证

```text
workspace: 139 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 同进程测试；跨进程锁由 fs2 提供；
- 未在 kind 复验；
- 未测试 NFS 语义。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（139 项）
```
