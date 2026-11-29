# R302 · 主 CommitLog 20 位目录布局

> 日期：2026-11-30  
> 结果：主 CommitLog（`commitlog-{shard}`）也改为目录布局，首段 `00000000000000000000`，轮转段按 20 位 base offset；compaction/retention 适配目录替换。

---

## 1. 变更

- Broker 主 CommitLog 使用 `CommitLog::open_dir`；
- compaction：
  - 临时目录 `commitlog-{shard}.compact`；
  - 删除旧 `commitlog-{shard}` 目录/旧文件；
  - rename 临时目录 -> 正式目录；
  - 重新 `open_dir`；
- retention `trim_prefix`：
  - 记录旧 segment 路径；
  - 删除被裁段；
  - 将剩余段重命名为 `000...` + 20 位 base；
  - `reopen_segments` 支持现代命名；
- `reopen_segments` 同样支持 20 位轮转。

## 2. 测试

- `metadata_logs_compact_on_open` 读取 `offsets/000...`；
- compaction 测试读取 `commitlog-0/000...`；
- `retention_trims_commitlog_and_persists_base` 通过；
- 全量：

```text
workspace: 104 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 旧 `<base>`/`<base>.N` 数据不会自动迁移；
- 目录 rename 在 Windows 上要求所有 handle 已释放；
- 未做跨平台掉电测试。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（104 项）
```
