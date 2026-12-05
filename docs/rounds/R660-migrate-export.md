# R660 · 4.9.8 迁移工具：目录扫描 + 反向导出

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G2（4.9.8 存储互操作）
> 结果：`migrate-4x` 支持**目录扫描**（多 CommitLog 分段按文件名顺序）与**反向导出**（mq-rust store → 4.9.x CommitLog 字节流）。测试 253 → 255。

---

## 1. 新增能力

```text
migrate-4x --commitlog <file|dir> [--store-root <dir>] [--queue-nums N] [--dry-run]
migrate-4x --store-root <dir> --queue-nums N --export-4x <file>
```

- **目录扫描**：`--commitlog` 指向 4.9.8 `commitlog/` 目录时，读取其中所有普通文件并按文件名排序后依次解析（分段顺序 = 写入顺序）；
- **反向导出**：遍历 store 的 topic × queue，按 offset 读出消息，构造 `CommitLogRecord` 并用新增的 `encode_commitlog()` 写回 4.9.x 布局；`physical_offset` 按写入位置自动赋值；
- `commitlog4x::encode_record()/encode_commitlog()` 与 `parse_commitlog()` 互为逆操作（字节级布局一致）。

## 2. 测试（+2）

- `commitlog4x::tests::encodes_records_that_parse_back_identically`：编码两条记录 → 解析回来字段/属性/physical_offset 一致；
- `migrate_4x_scans_a_directory_and_exports_back_to_4x`：目录内两个分段文件 → `--dry-run` 解析 2 条 → 导入 store → `--export-4x` 导出 → 重新解析导出文件，topic/body/queue_offset/顺序 physical_offset 全部正确。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 255 passed / 0 failed
```

> 期间一次 `grpc_offsets_query_and_update` 出现 h2 FRAME_SIZE_ERROR 偶发，重跑全量后 255 项全绿。

## 3. 仍存差异

| 项 | 说明 |
|---|---|
| 真实数据验证 | fixture 为字节级构造，未用真实 4.9.8 broker 数据目录 |
| offset 保持 | 导入时队列/物理 offset 重排（4.9.8 → mq-rust 单向），导出时按 mq-rust 布局重新编号 |
| 索引文件 | 未迁移 `consumequeue/`、`index/`，导入后由 broker 重建 |

## 4. 下一步

- R661：G16 剩余码（307/317/329），或 G4 checkpoint/abort；也可安排 G19 多节点部署验证。
