# R362 · QUERY_MESSAGE 返回真实索引更新时间

> 日期：2026-12-01  
> 结果：`QueryMessageResponseHeader.indexLastUpdatePhyoffset/Timestamp` 从固定 0/now 改为 IndexFile 最后更新值。

---

## 1. 变更

- `IndexFile::last_update()` 返回 `(end_phy_offset, end_timestamp_ms)`；
- `BrokerStore::index_last_update()` 读取索引文件；
- `QUERY_MESSAGE` 响应使用该值；索引为空时回退 now。

## 2. 测试

`time_query_uses_timestamp_bounds` 增加：

```text
last_update() == (300, 3000)
```

```text
mq-store index: 5 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 单索引文件（未按 topic 分索引）；
- Java Admin 的 Key 过滤行为不变；
- 未复测 Java QueryResult 时间戳。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
