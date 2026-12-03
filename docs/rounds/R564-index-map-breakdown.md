# R564 · 拆分 `index_maps_us`：msg_index vs physical_index

> 日期：2026-12-04  
> 结果：`/raft/state` 新增 `index_msg_map_us`、`index_physical_map_us`，分别计时两个 HashMap 的插入，用于定位 index_maps 375s 的来源。

---

## 1. 背景

R563 async+固定 CPU：

```text
index_maps_us=375,137,950
index_us=378,307,303
```

`index_maps` 成为最大阶段，但不知道是 msg_index 还是 physical_index。

## 2. 变更

```text
INDEX_MSG_MAP_US        msg_index 插入累计
INDEX_PHYSICAL_MAP_US   physical_index 插入累计
```

插入循环分别计时，Admin 输出：

```json
{"index_msg_map_us":123,"index_physical_map_us":456}
```

## 3. 用途

- 若 msg_index 明显更大 → 主键 String clone/HashMap 扩容；
- 若 physical_index 更大 → i64 键/值 clone；
- 为空可考虑合并/去掉某个索引。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 后续

- 构建后跑 60s/600s，读两个字段；
- 按结果优化（reserve、Arc<str>、合并索引）。
