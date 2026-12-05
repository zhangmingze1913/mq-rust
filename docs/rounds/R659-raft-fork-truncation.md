# R659 · Raft 冲突尾部截断验证（G10）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G10（主从 quorum）
> 结果：openraft 冲突路径使用的 `RaftLogStorage::truncate_after` 已有实现，但缺少"截断 + 新 leader 覆盖 + 重启持久"的验证；本轮补齐测试。测试 252 → 253。

---

## 1. 背景

G10 此前标注"分叉尾部截断未做"。核查发现：

- `DiskLogStore` 已实现 `RaftLogStorage::truncate_after`（内存状态 + 重写文件 + 同步到 openraft memstore 内核）；
- `append` 对同 index 的新条目会替换旧条目并重新排序；
- openraft 在 follower 发现冲突时会调用 `truncate_after` —— 即"分叉尾部截断"的存储契约已具备，但没有测试锁定该行为。

## 2. 测试（+1）

`disk::tests::conflicting_tail_is_truncated_and_replaced`：

1. 追加 term=1、index=1..3 三条空日志；
2. `truncate_after(Some(log_id(index=2)))` → 仅剩 index 1、2；
3. 追加 term=2、index=2 的替换条目（模拟新 leader 覆盖冲突位置）；
4. 关闭并重新打开 store：日志仍为 2 条，index=2 的 term 为 2、index=1 的 term 为 1 —— 截断与覆盖在重启后保持。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 253 passed / 0 failed
```

## 3. 仍存差距

| 项 | 说明 |
|---|---|
| 多节点真实分叉 | 未模拟 leader 切换后的网络分区/日志分叉端到端场景 |
| 与 broker 集成 | 已验证存储层契约；broker 层 quorum 行为沿用现有 Raft 测试 |

## 4. 下一步

- R660：G2 反向互读/目录遍历，或 G16 剩余码（307/317/329），或 G19 多节点部署验证。
