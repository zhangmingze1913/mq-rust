# R277 · IndexFile mmap

> 日期：2026-11-29  
> 结果：IndexFile 改为 `memmap2::MmapMut`，put/get/时间查询直接内存访问；CommitLog/CQ 仍为文件 IO。

---

## 1. 变更

- `mq-store` 增加 `memmap2 = "0.9"`；
- `IndexFile`：
  - 打开时 `set_len(420,000,040)` 后 `MmapMut::map_mut`；
  - Header/Slot/Entry 读写直接操作映射内存；
  - `sync()` 调用 `MmapMut::flush()`；
  - 不再使用 `File::seek/read/write`。

## 2. 测试

```text
mq-store: 11 项通过
workspace: 98 项通过
cargo fmt / clippy: 通过
```

覆盖：冲突链、重开、时间查询、默认 420,000,040 字节。

## 3. 边界

- 仅 IndexFile mmap；CommitLog 与 ConsumeQueue 仍是普通文件 IO；
- `mmap` 的 crash 一致性依赖 OS 页回写；sync 模式仍需 `flush`；
- Windows/Linux 双平台测试通过（本机 Windows + WSL）。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（98 项）
```
