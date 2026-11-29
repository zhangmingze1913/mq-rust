# R296 · ConsumeQueue 20 位文件名与 queue 目录

> 日期：2026-11-29  
> 结果：CQ 路径改为 `topic/{queueId}/{20位起始偏移}`，首段 `00000000000000000000`，轮转段按 `index * segment_entries` 命名；兼容旧 `<queueId>.cq` 读取。

---

## 1. 变更

- `cq_path`：

```text
store/cq/{topic}/{queueId}/00000000000000000000
```

- `ConsumeQueue::segment_path`：
  - index 0：`00000000000000000000`；
  - index > 0：`format!("{:020}", index * segment_entries)`；
- 打开/重开优先现代文件名，找不到时回退旧 `<queueId>.cq` / `.1`；
- truncate/drop_prefix 同时移除现代与旧文件；
- 修复 `repair_cq` 路径与 `cq_path` 一致。

## 2. 测试

- `consumequeue_rotates_segments` 断言 `00000000000000000004` / `00000000000000000008`；
- Broker CQ repair/persist 测试路径更新为 `orders/0/000...`；
- 全部通过：

```text
workspace: 103 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- CommitLog 仍是 `<base>` / `<base>.N`，不是 20 位；
- 首次启动不会自动把旧 `cq/orders/0.cq` 迁移到新目录；
- 旧文件只在显式用旧 base 打开时回退读取。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（103 项）
```
