# R289 · CQ repair 生命周期修复

> 日期：2026-11-29  
> 结果：CQ 修复/重写前先清空 `self.cq` 缓存，避免旧 handle/mmap 与 truncate 竞争；为后续 CQ mmap 铺路。

---

## 1. 问题

R288 尝试 CQ mmap 时，`consume_queue_repair_on_open` 在 Windows 报：

```text
Io(Os { code: 1224, ... "请求的操作无法在使用用户映射区域打开的文件上执行。" })
```

根因：CQ 重放阶段 `append_cq` 已把 CQ 放入 `self.cq` 缓存并可能映射；`repair_cq` 重新打开同一路径并 truncate，旧 handle 仍存活。

## 2. 修复

`repair_cq` 开头：

```rust
self.cq.write().unwrap().clear();
```

先释放所有 CQ handle，再重写/截断。

## 3. 测试

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
```

`consume_queue_repair_on_open` 通过；现有 CQ 分段/重写/保留测试通过。

## 4. 边界

- 本轮未重新启用 CQ mmap；
- 只是修复生命周期，下一轮可在此基础上重试；
- CommitLog 读 mmap 保持启用。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
