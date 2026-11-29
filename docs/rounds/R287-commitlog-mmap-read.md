# R287 · CommitLog 读路径 mmap

> 日期：2026-11-29  
> 结果：CommitLog segment 打开时 `Mmap` 映射，`read_at` 直接读映射；写入后失效、读取时按需重映射。写路径仍为文件 IO。

---

## 1. 实现

- `CommitSegment` 新增 `map: Option<Mmap>`；
- 打开/恢复时对已有文件 `Mmap::map`；
- `append` / `append_batch` 写完后 `map = None`（失效）；
- `read_at`：
  - 若映射覆盖 header/payload，直接切片；
  - 否则重映射文件；
- `recover` 截断前先 `map = None`，避免 Windows “文件被映射无法截断”。

## 2. 测试

```text
mq-store: 12 项通过
workspace: 102 项通过
cargo fmt / clippy: 通过
```

覆盖：追加/读取、分段、恢复截断、CRC 校验。

## 3. 边界

- 只 mmap **读**；CommitLog 写仍是 `File::write`；
- CQ 尚未 mmap；
- `recover` 仍需先解除映射再 `set_len`；
- 文件增长时按需重映射，非固定 1GB 映射。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
