# R424 · GET_SYSTEM_TOPIC_LIST_FROM_BROKER(305)

> 日期：2026-12-01  
> 结果：Broker 新增 305 请求，返回 `{brokerAddr, topicList}` 系统主题列表。

---

## 1. 变更

```json
{
  "brokerAddr": "172.18.0.3:10921",
  "topicList": [
    "TBW102",
    "%RETRY%full_link_consumer",
    "RMQ_SYS_TRACE_TOPIC",
    "RMQ_SYS_TRANS_HALF_TOPIC",
    "RMQ_SYS_TRANS_OP_HALF_TOPIC"
  ]
}
```

## 2. 用途

- 对齐 4.9.8 `GET_SYSTEM_TOPIC_LIST_FROM_BROKER = 305`；
- Java Admin 查询系统主题时可解析。

## 3. 验证

```text
workspace: 131 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- topicList 为固定集合，不含动态创建的 group；
- 未实现 namesrv 的 304；
- 未用 Java `getSystemTopicList` 实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（131 项）
```
