# R485 · 异步 index_log 重启恢复测试

> 日期：2026-12-03  
> 结果：新增 `async_index_log_recovers_after_restart`，异步写两条后立即重启，`message_by_id` 均可查；测试数 137。

---

## 1. 测试

```text
open opts(index_log_async=true)
append_batch(ASYNC1, ASYNC2)
drop store
sleep 200ms
reopen opts(index_log_async=false)
message_by_id("ASYNC1"/"ASYNC2") -> Some
```

## 2. 意义

- 验证 R484 的回放结论：
  - 异步队列未落盘的尾部，由 commitlog 回放补齐；
- 覆盖异步线程与重启的并发窗口（sleep 200ms）；
- 不依赖 Docker/K8s。

## 3. 验证

```text
workspace: 137 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 200ms 等待不是严格同步；
- 未模拟进程崩溃（drop 是正常析构）；
- 未验证大量数据。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（137 项）
```
