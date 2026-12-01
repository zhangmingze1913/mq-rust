# R391 · Broker `.broker.meta` 持久化与 RegisterCode

> 日期：2026-12-01  
> 结果：Broker 首次启动生成 `<store>/.broker.meta`（broker_id + register_code），重启复用；applyBrokerId 携带 RegisterCode。

---

## 1. 变更

`BrokerIdentity::load_or_create(path, fallback_id)`：

```json
{ "broker_id": 1, "register_code": "..." }
```

- 存在且 code 非空：直接复用；
- 不存在：用 fallback id 与随机 code 原子写入；
- 启动时读取，applyBrokerId URL 附加 `registerCode`。

## 2. 测试

新增 `broker_identity_persists_id_and_code`：

```text
首次 load_or_create(...,7) -> id=7, code 非空
再次 load_or_create(...,99) -> 与首次相同
```

```text
mq-broker controller: 1 项通过
workspace: 130 项通过
```

## 3. 边界

- 未调用 `getNextBrokerId`，仍由 raft_id 推导；
- 未实现 `.broker.meta.temp` CAS 流程；
- 冲突时仅 Controller 返回 409，Broker 未重试换 id。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```
