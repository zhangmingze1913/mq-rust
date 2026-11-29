# R288 · ConsumeQueue mmap 尝试（回退）

> 日期：2026-11-29  
> 结果：CQ mmap 读路径在 Windows 上与 `truncate/set_len` 冲突，测试失败；已回退，保留 CommitLog 读 mmap。

---

## 1. 尝试

- `ConsumeQueue` 增加 `maps: Vec<Option<Mmap>>`；
- 打开/读取时映射 CQ segment；
- 追加后使映射失效；
- `read` 优先走映射，否则文件 IO。

## 2. 失败

```text
consume_queue_repair_on_open:
called `Result::unwrap()` on an `Err` value:
Io(Os { code: 1224, ... "请求的操作无法在使用用户映射区域打开的文件上执行。" })
```

Windows 下，CQ 被 mmap 后，Broker 的 `repair_cq` / `truncate` 调用 `set_len` 失败。

## 3. 处理

- `git checkout -- crates/mq-store/src/lib.rs` 回退 CQ mmap；
- 保留 R287 的 CommitLog 读 mmap；
- 回归：

```text
workspace: 102 项通过
```

## 4. 结论

- CQ mmap 需要“先统一 unmap 再 truncate/repair”的生命周期设计；
- 当前 CQ 修复逻辑（重写/截断）与 mmap 冲突，直接映射不安全；
- 下一轮若继续，需要：
  1. CQ repair 前显式 drop 所有映射；
  2. 或改成固定大小映射 + 逻辑长度元数据；
  3. Windows/Linux 双平台测试。

## 5. 质量门禁

```text
cargo test --workspace  102 项通过（回退后）
```
