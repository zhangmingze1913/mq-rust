# R353 · 时间查询跳过 IndexFile 全表扫描，仍 208

> 日期：2026-11-30  
> 结果：`QUERY_MESSAGE` 时间查询改为只做队列扫描（避免 IndexFile 20M 条目遍历），Java `MQAdminImpl.queryMessage` 仍返回 208；裸 Remoting 查询同一 broker 可解码 3 条。

---

## 1. 变更

key 为空、带 begin/end 时：

```text
不再调用 query_by_time（O(index entries)）
直接 for queue: store.read(topic, queue, 0, max)
按 store_timestamp 过滤
```

## 2. 裸 Remoting 对照

`MqRustRawQuery` 直接向 `mq-broker-2:10921` 发 `QUERY_MESSAGE`：

```text
RAW_QUERY code=0 bodyLen=579 decoded=3 error= header=ts=1796045472261
```

说明响应头/体在该 broker 上可被 Java 正确解码。

## 3. Java Admin 仍失败

```text
MQClientException: CODE: 208 DESC: query message by key finished, but no message.
```

## 4. 判断

- Broker 查询与响应编码本身可用（裸调用验证）；
- `MQAdminImpl` 会遍历路由中的多个 broker，某一路由/回调组合可能失败；
- 需确认 Admin 实际请求的 broker 与每个 broker 的响应。

## 5. 质量门禁

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```
