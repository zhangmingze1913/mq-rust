# R350 · 时间查询定位：Broker 命中 3 条，Java 仍报 208

> 日期：2026-11-30  
> 结果：请求头带 `beginTimestamp/endTimestamp/key=""`；Broker 日志显示 `count=3`，但 Java 客户端仍抛 `CODE: 208`，问题在响应编码/解析。

---

## 1. 请求

```text
ext = {
  "_UNIQUE_KEY_QUERY": "false",
  "beginTimestamp": "1796043802339",
  "endTimestamp": "1796043922775",
  "key": "",
  "maxNum": "16",
  "topic": "QUERY_TIME_TEST4"
}
```

## 2. Broker

```text
query message result count=3 from=1796043802339 to=1796043922775
```

说明时间过滤与队列扫描回退已命中。

## 3. Java 侧

仍：

```text
MQClientException: CODE: 208 DESC: query message by key finished, but no message.
```

## 4. 判断

- 查询逻辑不是问题；
- 响应体/响应头格式未满足 Java `MQClientAPIImpl.queryMessage` 的解析；
- 需对比 `QueryMessageResponseHeader` 字段与 `MessageDecoder` 期望。

## 5. 变更

请求/结果日志降为 `debug`，避免生产刷屏。

## 6. 质量门禁

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```
