# R301 · 二级日志目录布局（20 位）

> 日期：2026-11-30  
> 结果：half/op_half/retry/delay/index/offsets 六类日志改为目录布局：`<name>/00000000000000000000`，轮转段使用 20 位 base offset。

---

## 1. 变更

- `CommitLog::open_dir`：
  - 首段 `<dir>/00000000000000000000`；
  - 轮转段 `<dir>/{:020}`（base offset）；
- `modern_names` 标志控制命名，旧 `open`/`open_with_segment` 保持 `<base>`/`<base>.N`；
- `segment_path`/`truncate` 支持现代命名；
- 打开现代目录时，空首段不会重复扫描同名轮转文件。

Broker 仅对二级日志使用目录布局：

```text
half/op_half/retry/delay/index/offsets
```

主 CommitLog（commitlog-0/1/2）仍保持旧布局，compaction 不变。

## 2. 测试

- 更新 `metadata_logs_compact_on_open` 读取 `offsets/00000000000000000000`；
- 全量：

```text
workspace: 104 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 主 CommitLog 仍不是 20 位；
- 旧数据不会自动迁移到目录布局；
- compaction 仍只针对主 CommitLog。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（104 项）
```
