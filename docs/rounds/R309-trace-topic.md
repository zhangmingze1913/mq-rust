# R309 · RMQ_SYS_TRACE_TOPIC

> 日期：2026-11-30  
> 结果：新增 `--trace-topic`；开启后 TraceEvent 同时写入 `RMQ_SYS_TRACE_TOPIC` 的普通 CommitLog/CQ，可用 `read`/gRPC/HTTP 查询。

---

## 1. 开关

```bash
mq-broker --trace-topic ...
```

默认关闭，避免每条消息双写。

## 2. 实现

- `TraceLog` 新增 `topic_store: Mutex<Option<Arc<BrokerStore>>>`；
- `attach_store(store)`；
- `record` 在写 JSONL/内存后调用 `persist_topic`：
  - topic = `RMQ_SYS_TRACE_TOPIC`；
  - body = TraceEvent JSON；
  - properties = `TRACE_EVENT` + `MSG_ID`；
  - `store.append`。
- `main` 在 trace 创建后按开关 attach。

## 3. 测试

`trace_topic_mirrors_events`：

```text
attach store -> record send/MSG-1
read(RMQ_SYS_TRACE_TOPIC) == 1
body JSON event=send, msg_id=MSG-1
```

```text
workspace: 109 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 默认关闭；
- Trace Topic 消息同样进入 CommitLog/CQ，增加写放大；
- 没有 retention/消费端；
- 属性使用我们自己的分隔符，不是 RocketMQ Trace 协议。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（109 项）
```
