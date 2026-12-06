# R762 · 28 `commitLogDirCapacity`（磁盘容量字符串）

> 日期：2026-12-06
> 计划来源：[R745/R751](../rounds/R751-disk-ratio.md) 的后续（4.9.8 runtime info 还包含容量描述）
> 结果：28 新增 `commitLogDirCapacity`（`Total : X, Free : Y.` 人类可读字节），基于同一 statvfs 数据。测试保持 309（扩展现有测试）。

---

## 1. 变更

- `server.rs`：把 `disk_used_ratio` 重构为基于 `disk_space(path) -> Option<(total, free)>`；新增 `human_bytes` 与 `commitLogDirCapacity` 字段；
- 非 Unix / statvfs 失败时输出 `Total : 0.0B, Free : 0.0B.`。

## 2. 测试（扩展，+0）

`runtime_info_reports_real_counters` 追加：`commitLogDirCapacity` 含 `Total :` 与 `Free :`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 309 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 数据来源 | store 根所在文件系统的 total/free |
| 单位 | B/KB/MB/GB/TB，保留 1 位小数 |
| 非 Unix | 0 值占位 |

## 4. 下一步

- R763：终审归档到 309 项；或继续 28/其它管理码保真。
