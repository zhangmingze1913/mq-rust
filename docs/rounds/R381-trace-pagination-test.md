# R381 · Trace 时间/分页测试

> 日期：2026-12-01  
> 结果：新增 `trace_admin` 集成测试，验证 `/traces?from&to&offset&limit`。

---

## 1. 测试

```text
trace.record("send", "trace-topic", ...) x3
GET /traces?topic=trace-topic&limit=1&offset=1
GET /traces?topic=trace-topic&from=now-60s&to=now+60s
```

断言事件字段、分页偏移和时间过滤。

## 2. 验证

```text
mq-broker trace_admin: 1 项通过
workspace: 121 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 只验证 HTTP 层分页；
- 未验证 trace 文件轮转；
- 未用 Grafana 复测。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（121 项）
```
