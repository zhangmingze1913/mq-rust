# R345 · Broker 自动申请 Controller BrokerId

> 日期：2026-11-30  
> 结果：Broker 启动时用 `raft_id-1` 自动 `applyBrokerId`，3 broker 分别登记 0/1/2，`next_broker_id=3`。

---

## 1. 变更

Broker 心跳线程启动前：

```text
broker_id = raft_id - 1
POST /controller/applyBrokerId?brokerId=<id>&addr=<advertise>
```

随后每 5s 心跳；heartbeat 响应继续同步 fenced。

## 2. 实测

3 broker 启动 60s 后：

```json
{
  "epoch": 1,
  "master": "mq-broker-1:10921",
  "sync_state_set": [
    "mq-broker-1:10921",
    "mq-broker-2:10921",
    "mq-broker-3:10921"
  ],
  "fenced": false,
  "next_broker_id": 3,
  "broker_ids": {
    "mq-broker-1:10921": 0,
    "mq-broker-2:10921": 1,
    "mq-broker-3:10921": 2
  }
}
```

- 自动分配连续 id；
- next=3；
- master 仍自动选出。

## 3. 验证

```text
workspace: 118 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- id 由 `raft_id` 推导，不调用 `getNextBrokerId`；
- 仍是 HTTP Controller；
- 无 id 冲突重试/回收。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（118 项）
```
