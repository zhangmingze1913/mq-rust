# R751 · 28 `commitLogDiskRatio` 真实磁盘占用

> 日期：2026-12-06
> 计划来源：[R745](../rounds/R745-runtime-counters.md) 的边界（磁盘占比恒 0.0）
> 结果：28 通过 `statvfs` 计算 store 所在文件系统的已用比例（0–1，4 位小数）；非 Unix 平台回退 0.0。测试 304（扩展现有用例）。

---

## 1. 变更

- `mq-broker/Cargo.toml`：`[target.'cfg(unix)'.dependencies] libc = "0.2"`；
- `store.rs`：新增 `pub fn root(&self) -> &Path`；
- `server.rs`：
  - `disk_used_ratio(path)`（unix）用 `libc::statvfs` 计算 `1 - free/total`，失败返回 None；
  - 非 unix 返回 None；
  - 28 的 `commitLogDiskRatio` 输出 `{:.4}`，None 时 0.0。

## 2. 测试（扩展，+0）

`runtime_info_reports_real_counters` 追加：`commitLogDiskRatio` 可解析为 f64，且 unix 下 > 0。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 304 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 语义 | 文件系统已用比例，非 commitlog 目录大小 |
| 平台 | 仅 Unix 有真实值，其他平台 0.0 |
| 精度 | 4 位小数 |

## 4. 下一步

- R752：终审归档到 304 项；或补充线程池指标等其余 28 字段。
