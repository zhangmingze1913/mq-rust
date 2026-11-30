# R355 · 时间查询 208 根因：MQAdminImpl 始终按 Key 过滤

> 日期：2026-11-30  
> 结果：反编译 `MQAdminImpl.queryMessage` 聚合段确认：非 uniqKey 路径只有在 `getKeys()` 非空且包含查询 key 时才加入结果；key="" 且消息无 KEYS 时直接跳过。时间查询 208 是客户端行为，不是 Broker 失败。

---

## 1. 关键字节码

```text
keys = msg.getKeys(); topic = msg.getTopic();
if (keys == null) goto loop_end      // 跳过，不加入
for (k : keys.split(" ")) {
    if (key.equals(k) && reqTopic.equals(topic)) { matched = true; add; }
}
```

- 消息有 KEYS：`key=""` 不匹配任何 key -> 丢弃；
- 消息无 KEYS：`getKeys()==null` -> 直接跳过；
- 因此 `queryMessage(topic, "", ...)` 必然为空并抛 208。

## 2. 对照

- 裸 Remoting `QUERY_MESSAGE`（无 key）返回 `decoded=3`；
- Broker 日志 `count=3`；
- 逐 Broker `MQClientAPIImpl.queryMessage` 均 `code=0 body=519`；
- Admin 仍 208，与上述过滤逻辑一致。

## 3. 结论

- Broker 时间查询可用（裸 Remoting/管理接口）；
- Java `MQAdminImpl.queryMessage` 不适合纯时间范围查询；
- 之前把 208 当作 Broker 响应问题，已修正判断。

## 4. 质量门禁

```text
workspace: 118 项通过（未改 Rust）
```
