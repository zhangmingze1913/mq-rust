# R392 · Broker 首次注册调用 getNextBrokerId

> 日期：2026-12-01  
> 结果：Broker 没有 `.broker.meta` 时先向 Controller 请求 `getNextBrokerId`，成功则用该 id 创建身份；失败回退 `raft_id-1`。

---

## 1. 变更

```text
identity = BrokerIdentity::load(.broker.meta)
if none:
    id = fetch_next_broker_id(controller) or raft_id-1
    BrokerIdentity::new(id).save(.broker.meta)
```

随后 `applyBrokerId` 携带 `registerCode`。

## 2. 边界

- 只请求一次，未做 id 冲突重试；
- 已有 `.broker.meta` 时不请求；
- Controller 不可达时回退。

## 3. 验证

```text
mq-broker controller: 4 项通过
workspace: 130 项通过
cargo fmt / clippy: 通过
```

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```
