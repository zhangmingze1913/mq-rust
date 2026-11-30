# R347 · QUERY_MESSAGE 时间范围过滤

> 日期：2026-11-30  
> 结果：`QUERY_MESSAGE` 在 key 为空且带 begin/end timestamp 时走 IndexFile 时间查询，并按 topic/key 过滤。

---

## 1. 逻辑

```text
if key 非空:
    query_by_key(topic, key, max)
elif begin/end > 0:
    query_by_time(begin, end, max)
else:
    []
retain(topic == req.topic && (key空 || KEYS 包含 key))
```

## 2. 验证

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```

仍未 Java SDK 实测。

## 3. 边界

- `query_by_time` 跨 topic，返回后过滤；
- key 匹配仅按空格分隔的 `KEYS`；
- 时间边界仍依赖 IndexFile 时间索引精度。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
