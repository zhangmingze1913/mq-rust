# R395 · `.broker.meta` 与 RegisterCode 实测

> 日期：2026-12-01  
> 结果：3 broker 启动后各自生成 `.broker.meta`；Controller 记录 broker_ids 与 register_codes，master 对齐 Raft leader。

---

## 1. Broker meta

`mq-broker-1 /data/.broker.meta`：

```json
{ "broker_id": 1, "register_code": "1a230c079a81" }
```

## 2. Controller 状态

```json
{
  "epoch": 2,
  "master": "mq-broker-3:10921",
  "next_broker_id": 3,
  "broker_ids": {
    "mq-broker-1:10921": 1,
    "mq-broker-2:10921": 0,
    "mq-broker-3:10921": 2
  },
  "register_codes": {
    "mq-broker-1:10921": "1a230c079a81",
    "mq-broker-3:10921": "1a230c07a701",
    "mq-broker-2:10921": "1a230c076121"
  },
  "leaders": {
    "mq-broker-3:10921": true,
    "mq-broker-1:10921": false,
    "mq-broker-2:10921": false
  }
}
```

- 每个 broker 持久化 id/code；
- Controller 保存相同 code；
- master=broker3 与 leaders 一致；
- id 分配顺序为 1/0/2（按 apply 到达顺序），不是固定 raft_id-1。

## 3. 验证

```text
workspace: 130 项通过（代码未变）
```

## 4. 边界

- 未验证重启后 code 复用；
- 未验证冲突重试日志；
- 未实现完整 RegisterBrokerToController 响应。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（130 项）
```
