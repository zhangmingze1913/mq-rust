# R444 · CQ 批量写入只取一次全局锁

> 日期：2026-12-02  
> 结果：`append_cq_batch` 在分组循环外获取一次 `cq.write()`，每批从最多 8 次全局写锁降为 1 次。

---

## 1. 变更

之前：

```text
for (topic, queue) in groups:
    let mut map = self.cq.write()
    ...
```

现在：

```text
let mut map = self.cq.write()
for (topic, queue) in groups:
    ...
```

## 2. 影响

- 一个 256 条、8 队列批次从 8 次全局 `RwLock` 写锁降为 1 次；
- 每个 CQ 仍然单独 `Mutex` 锁，串行 append；
- 语义/顺序不变。

## 3. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 持锁范围覆盖整个批次，读路径会短暂阻塞；
- 只减少全局锁次数，不减少 CQ 内部锁；
- 未做性能压测（环境退化）。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```
