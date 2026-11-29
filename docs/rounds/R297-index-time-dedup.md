# R297 · IndexFile 时间查询去重

> 日期：2026-11-29  
> 结果：同一消息多个 Key 会在 IndexFile 中产生多条索引；`query_by_time` 之前会返回重复消息，现按 physical offset 去重。

---

## 1. 问题

消息同时有 `KEYS=K1 K2` 时：

```text
topic#K1 -> phy 100
topic#K2 -> phy 100
```

`query_by_time` 扫描全部 Index Entry，会把 phy 100 返回两次，Broker 再映射成两条相同消息。

## 2. 修复

- `IndexFile::query_by_time` 增加 `HashSet<phy_offset>`；
- 仅当 offset 首次出现时 push。

## 3. 测试

新增 `time_query_dedups_multiple_keys_for_same_message`：

```text
K1/K2 -> phy 100
K3    -> phy 200
query_by_time(1000,1000) -> 2 条（100/200 各一次）
```

```text
workspace: 104 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- `query_by_key` 不涉及多 Key 重复；
- 去重仅按 physical offset，不按 msg_id；
- 仍不是完整 RocketMQ QueryMessage 返回体。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（104 项）
```
