# R346 · Remoting QUERY_MESSAGE（按 Key 查询）

> 日期：2026-11-30  
> 结果：新增 RocketMQ `QUERY_MESSAGE(12)` 处理：解析 topic/key/maxNum，用 IndexFile 查询并返回消息列表。

---

## 1. 协议

新增：

```text
request_code::QUERY_MESSAGE = 12
```

请求头：

```text
topic, key, maxNum, beginTimestamp, endTimestamp
```

响应头：

```text
indexLastUpdatePhyoffset
indexLastUpdateTimestamp
```

Body：按 `StoredMessage::encode` 拼接消息。

## 2. 实现

- ACL 归类为 `READ`；
- `store.query_by_key(topic, key, max)`；
- 返回 `SUCCESS`，即使结果为空（Java 侧按空列表处理）；
- 无索引文件时返回空。

## 3. 验证

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```

**尚未用 Java SDK `queryMessage` 实测**，仅协议/编译验证。

## 4. 边界

- begin/end timestamp 暂未用于过滤；
- 未区分 `QUERY_MESSAGE` 的 `maxNum` 上限外的截断语义；
- 未实现 Java 端 `QueryResult` 的全部统计字段。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
