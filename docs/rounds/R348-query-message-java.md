# R348 · Java SDK QUERY_MESSAGE 实测通过

> 日期：2026-11-30  
> 结果：用 RocketMQ 4.9.8 Java SDK `MQAdminImpl.queryMessage` 实测 `QUERY_MESSAGE(12)`，按 Key 成功查到消息。

---

## 1. 测试方法

`tests/java/MqRustQuery.java`：

```text
DefaultMQProducer 发送带 KEYS 的消息
-> MQAdminImpl(producer.getMqClientFactory())
-> queryMessage(topic, key, 16, 0, Long.MAX_VALUE)
```

## 2. 结果

```text
QUERY_RESULT count=1 firstKey=query-key-1
```

Java SDK 正常解析响应头与消息列表。

## 3. 验证

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仅验证按 Key 查询；
- 时间范围查询未单独实测；
- `indexLastUpdatePhyoffset` 目前固定 0。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
