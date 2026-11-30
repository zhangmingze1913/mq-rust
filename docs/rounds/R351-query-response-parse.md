# R351 · QUERY_MESSAGE 响应解析：Java 回调要求 code=0 且 body 可解码

> 日期：2026-11-30  
> 结果：反编译 `MQAdminImpl$1.operationComplete` 确认：响应码非 0 时直接丢弃；code=0 时解码 `QueryMessageResponseHeader`，再用 `MessageDecoder.decodes(body, true)` 构造 `QueryResult`。

---

## 1. 回调逻辑

```text
switch (response.getCode()) {
  case 0:
    header = decodeCommandCustomHeader(QueryMessageResponseHeader.class);
    list = MessageDecoder.decodes(ByteBuffer.wrap(response.getBody()), true);
    queryResultList.add(new QueryResult(header.indexLastUpdateTimestamp, list));
  default:
    log.warn("getResponseCommand failed", code, remark);
}
```

`MQAdminImpl` 在结果为空时抛 `QUERY_NOT_FOUND(208)`。

## 2. 当前事实

- Broker 日志 `query message result count=3`；
- 请求头 begin/end/key 正确；
- Java 仍抛 208。

## 3. 推断

- 响应码可能非 0，或
- body 未被 `MessageDecoder.decodes` 解析出消息（返回空/异常）。

下一步：记录 `body.len()` 与响应 code，逐字节对比 Pull 响应。

## 4. 质量门禁

```text
workspace: 118 项通过（未改 Rust）
```
