# R349 · QUERY_MESSAGE 时间查询 Java 实测未通过

> 日期：2026-11-30  
> 结果：Java `MQAdminImpl.queryMessage(topic, "", max, begin, end)` 仍返回 `CODE: 208`（无消息）；已加队列扫描回退，但未观察到生效。

---

## 1. 测试

`tests/java/MqRustQueryTime.java`：

```text
发送 3 条带 KEYS 的消息
queryMessage(topic, "", 16, now-60s, now+60s)
```

结果：

```text
MQClientException: CODE: 208 DESC: query message by key finished, but no message.
```

## 2. 已加回退

Broker 在 key 为空、时间范围非零且 IndexFile 结果为空时：

```text
for queue in 0..queue_nums:
    store.read(topic, queue, 0, max)
    filter store_timestamp in [begin, end]
```

仍返回空，说明 Java 侧请求头可能未带 `beginTimestamp/endTimestamp`，或 `queryMessage` 在空 key 时未发 `QUERY_MESSAGE`。

## 3. 验证

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```

按 Key 查询（R348）仍通过。

## 4. 后续

- 打印 `QUERY_MESSAGE` 请求 ext 字段确认；
- 或改用时间范围 + 非空 key；
- 不宣称时间查询可用。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
