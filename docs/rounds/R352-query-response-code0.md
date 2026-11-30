# R352 · 时间查询响应：code=0、body=588B，Java 仍 208

> 日期：2026-11-30  
> 结果：Broker 响应码 0、body 588 字节；Java 仍抛 208，问题在响应头解码或 body 的消息列表解码。

---

## 1. 实测

Broker 日志：

```text
query response prepared code=0 body_len=588
```

Java：

```text
MQClientException: CODE: 208 DESC: query message by key finished, but no message.
```

## 2. 回调条件

```text
code == 0 && decodeCommandCustomHeader(QueryMessageResponseHeader) 成功
&& MessageDecoder.decodes(body, true) 返回非空列表
```

当前 code=0、body 非空，因此问题缩小到：

- `QueryMessageResponseHeader` 解码异常（被 catch 后无结果）；
- 或 `MessageDecoder.decodes` 解析为空/异常。

## 3. 下一步

- 记录响应 ext 字段；
- 对比 Pull 响应 body 与 Query body 的字节头；
- 检查 `MessageDecoder.decodes` 对 `MESSAGE_MAGIC_CODE`/total_size 的要求。

## 4. 变更

响应日志降为 `debug`。

## 5. 质量门禁

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```
