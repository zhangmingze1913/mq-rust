# R285 · Half 原地址属性 + Op 查询

> 日期：2026-11-29  
> 结果：Half 消息属性写入 `REAL_TOPIC` / `REAL_QUEUE_ID` / `REAL_QUEUE_OFFSET`；新增 `GET /tx/op` 查询 Op Topic。

---

## 1. Half 原地址属性

`prepare_half` 把消息写入 `RMQ_SYS_TRANS_HALF_TOPIC` 前追加属性：

```text
REAL_TOPIC=<原 Topic>
REAL_QUEUE_ID=<原 queue>
REAL_QUEUE_OFFSET=<原 offset>
```

与原 RocketMQ 的“改 Topic + 属性记录原地址”方向一致；当前 commit 仍使用 HalfEntry 中的原消息。

## 2. Op 查询

新增：

```text
GET /tx/op
```

返回 `RMQ_SYS_TRANS_OP_HALF_TOPIC` 的消息（最多 1000），包含 msg_id、body、properties。

## 3. 测试

`half_message_is_written_to_internal_topic_and_committed_to_original` 增加：

```text
half[0].properties REAL_TOPIC == "orders"
```

```text
workspace: 102 项通过
cargo fmt / clippy: 通过
docs consistency: OK
```

## 4. 边界

- `REAL_QUEUE_OFFSET` 当前总是 0（Half 阶段尚未分配原队列 offset）；
- commit 未从属性反解原地址，仍依赖 HalfEntry；
- `/tx/op` 只读，不提供清理/分页；
- 不是完整 RocketMQ 事务存储兼容。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（102 项）
```
