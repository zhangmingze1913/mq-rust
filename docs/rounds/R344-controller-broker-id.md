# R344 · Controller BrokerId 接口（DLedger 形状）

> 日期：2026-11-30  
> 结果：NameServer Controller 增加 `getNextBrokerId` / `applyBrokerId`，提供 DLedger Controller 风格的 BrokerId 分配语义。

---

## 1. 接口

```text
POST /controller/getNextBrokerId
POST /controller/applyBrokerId?brokerId=0&addr=mq-broker-1:10921
```

状态新增：

```json
{
  "next_broker_id": 2,
  "broker_ids": { "mq-broker-1:10921": 0, "mq-broker-2:10921": 1 }
}
```

规则：

- 同一 address 重复 apply 相同 id 幂等；
- 同一 address 换 id 返回 409；
- id 已被其他 address 占用返回 409；
- apply 成功推进 `next_broker_id`。

## 2. 测试

新增 `broker_ids_are_unique_and_advance_next`：

```text
next=0 -> apply(0,a) -> next=1
apply(0,a) 幂等
apply(1,b) -> next=2
apply(1,c) / apply(9,a) 均失败
```

```text
mq-namesrv: 4 项通过
workspace: 118 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 仍是 HTTP，不是 DLedger Remoting RPC；
- Broker 尚未自动申请 BrokerId；
- 无 Controller 集群复制。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
