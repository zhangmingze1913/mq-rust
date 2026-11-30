# R354 · 逐 Broker QUERY_MESSAGE 全部成功，MQAdminImpl 仍 208

> 日期：2026-11-30  
> 结果：`MQClientAPIImpl.queryMessage` 对 3 个 broker 的异步回调均为 `code=0 bodyLen=519`；`MQAdminImpl.queryMessage` 仍抛 208。

---

## 1. 逐 Broker 探测

`tests/java/MqRustAdminDebug.java`：

```text
ADMIN_DEBUG broker=mq-broker-1:10921 code=0 bodyLen=519
ADMIN_DEBUG broker=mq-broker-2:10921 code=0 bodyLen=519
ADMIN_DEBUG broker=mq-broker-3:10921 code=0 bodyLen=519
ADMIN_DEBUG ok=3
```

## 2. Admin 仍失败

```text
MQClientException: CODE: 208 DESC: query message by key finished, but no message.
```

## 3. 判断

- 传输、响应码、body、header 均正常；
- 问题在 `MQAdminImpl` 聚合/解码路径（或它对空 key 的额外判断）；
- 裸调用与逐 Broker 调用可用，因此不阻塞其它功能。

## 4. 边界

- 未继续反编译 `MQAdminImpl` 聚合段；
- 时间查询对 Java Admin 仍不可用；
- 按 Key 查询（R348）仍通过。

## 5. 质量门禁

```text
workspace: 118 项通过（未改 Rust）
```
