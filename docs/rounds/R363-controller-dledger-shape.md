# R363 · Controller DLedger 形状别名

> 日期：2026-12-01  
> 结果：NameServer Controller 增加 `registerBroker` 心跳别名与 `getSyncStateSet` 查询。

---

## 1. 接口

```text
POST /controller/registerBroker?addr=...&leader=true|false
GET  /controller/getSyncStateSet
```

- `registerBroker` 与 `heartbeat` 共用实现；
- `getSyncStateSet` 返回：

```json
{ "epoch": 1, "master": "mq-broker-1:10921", "syncStateSet": ["..."], "quorum": 2 }
```

## 2. 验证

```text
mq-namesrv: 5 项通过
workspace: 120 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍是 HTTP，不是 DLedger Remoting RPC；
- 字段名按 DLedger 风格包装，语义是本地 Controller；
- 未做 Controller 集群复制。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（120 项）
```
