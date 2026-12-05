# R669 · Trace 数据模型向 4.9.8 对齐（G14）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G14（Trace 结构）
> 结果：新增 4.9.8 `TraceBean`/`TraceContext` 形状与 `/traces/4x` 导出接口，现有 RocketMQ trace 工具可直接消费。测试 264 → 265。

---

## 1. 4.9.8 模型

`org.apache.rocketmq.client.trace.TraceContext`：

```text
traceType, timeStamp, regionId, regionName, groupName, costTime,
isSuccess, requestId, contextCode, accessChannel, traceBeans[]
```

`TraceBean`：

```text
topic, msgId, offsetMsgId, tags, keys, storeHost, clientHost, storeTime,
retryTimes, bodyLength, msgType, transactionState, transactionId,
fromTransactionCheck
```

## 2. 实现

- `crates/mq-broker/src/trace.rs`：新增 `TraceBean`、`TraceContext`（serde camelCase）；`contexts_4x(topic, limit)` 把内部 `TraceEvent` 映射为 4.9.8 结构：
  - 事件→`traceType`：send/pub→`Pub`、store→`Store`、consume/pull→`Sub`、before→`SubBefore`、after→`SubAfter`、end_transaction→`EndTransaction`、recall→`Recall`；
  - `groupName` 取事件 group，`requestId` 取 msgId，`msgType=Normal`、`transactionState=CommitMessage`、`accessChannel=LOCAL`；
  - 每条事件生成一个 TraceBean（topic/msgId/storeTime）。
- `crates/mq-broker/src/admin.rs`：新增 `GET /traces/4x?topic=&limit=`，返回 `TraceContext[]`。

## 3. 测试（+1）

`trace_admin.rs::trace_contexts_use_the_4x_shape`：记录一条 send 事件 → `GET /traces/4x` → 断言 `traceType=Pub`、`groupName`、`requestId`、`traceBeans[0].topic/msgId/msgType`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 265 passed / 0 failed
```

## 4. 仍存差距

| 项 | 说明 |
|---|---|
| 内部事件 | broker 仍记录自有 `TraceEvent` JSONL；4.9.8 形状是导出视图 |
| Trace 消息 | 未实现 4.9.8 客户端把 trace 数据发到 `RMQ_SYS_TRACE_TOPIC` 的接收/落盘 |
| 字段精度 | `offsetMsgId`/`tags`/`keys`/`bodyLength` 等未从存储回填（空/0） |

## 5. 下一步

- R670：G19 多节点 Raft 部署验证，或接收 `RMQ_SYS_TRACE_TOPIC` 的 trace 消息。
