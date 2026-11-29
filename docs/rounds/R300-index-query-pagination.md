# R300 · `/index/query` offset 分页

> 日期：2026-11-30  
> 结果：`/index/query` 新增 `offset`，返回 `offset/limit/count`；时间查询与 key 查询都支持分页。

---

## 1. 用法

```text
GET /index/query?topic=orders&key=K1&offset=10&limit=20
GET /index/query?from=1000&to=2000&offset=0&limit=50
```

- `limit`：默认 100，上限 1000；
- `offset`：默认 0，上限 100,000；
- 底层先取 `offset+limit`，再 `skip(offset).take(limit)`；
- 响应新增 `offset`、`limit` 字段。

## 2. 验证

```text
workspace: 104 项通过
cargo fmt / clippy: 通过
```

`CARGO_TARGET_DIR=H:\mq\target-r299` 绕过原 target 的残留测试进程锁。

## 3. 边界

- 分页在 Broker 内存结果上做，不是 IndexFile 偏移游标；
- 查询上限仍受 `limit` 约束；
- Java Remoting `QUERY_MESSAGE` 仍未实现。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（104 项）
```
