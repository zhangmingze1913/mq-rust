# R466 · index 分段：maps / index_log / index_file

> 日期：2026-12-02  
> 结果：`index_us` 拆成三个累计字段，便于区分内存索引、元数据日志与 IndexFile。

---

## 1. 变更

`append_batch` 的 index 段：

```text
maps       -> msg_index + physical_index 批量插入
index_log  -> JSON 编码 + append_batch
index_file -> put_many
```

`/raft/state` 新增：

```json
{
  "index_maps_us": 0,
  "index_log_us": 0,
  "index_file_us": 0
}
```

原 `index_us` 保留为三段总和。

## 2. 用途

- R465 关闭 IndexFile 后 `index_us` 仍高；
- 拆分后可判断是 maps、index_log 还是 IndexFile；
- `--no-index-file` 下 `index_file_us` 应为 0。

## 3. 验证

```text
workspace: 135 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只统计批量路径；
- 三段之和可能略小于 `index_us`（计时边界）；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（135 项）
```
