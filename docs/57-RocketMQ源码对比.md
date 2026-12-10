# 与 Apache RocketMQ 4.9.8 源码对比（R982）

> 日期：2026-12-10
> 对照源码：`apache/rocketmq` tag `rocketmq-all-4.9.8`
> （`common/protocol/RequestCode.java`、`broker/processor/SendMessageProcessor.java`、
> `broker/processor/AbstractSendMessageProcessor.java`）与
> `apache/rocketmq-apis` 的 `apache/rocketmq/v2/service.proto`。

---

## 1. Remoting 命令覆盖

mq-rust broker 已处理的 4.9.8 命令（按 RequestCode 编号）：

```text
10,11,12,13,14,15,17*,21,22,23,25,26,27,28,29,30,31,32,33,34,35,36,37,38,
41,42,43,45,46,50,51,52,53,100,101,102,200*,201*,202,203,204,206,207,208,
209,210,212,213,214,215,216,219,220,221,222,223,300,303,306,307,308,309,310,
314,315,316,317,320,321,322,323,328,329
```

（`*` 由 admin/管理路径实现。）未在 broker 端处理的是客户端方向命令
（`39 CHECK_TRANSACTION_STATE`、`326 PUSH_REPLY_MESSAGE_TO_CLIENT` 等）或 namesrv
命令（`103/104/105/106/206/216/304/318/319`，见 `mq-namesrv`）。
4.9.8 管理命令在本轮矩阵中 36/36 通过，没有发现客户端/console 会用而 broker 缺失的
命令。

**gRPC（5.x）**：`service.proto` 的 17 个 MessagingService RPC（QueryRoute、Heartbeat、
SendMessage、QueryAssignment、ReceiveMessage、AckMessage、ForwardMessageToDeadLetterQueue、
PullMessage、UpdateOffset、GetOffset、QueryOffset、EndTransaction、Telemetry、
NotifyClientTermination、ChangeInvisibleDuration、RecallMessage、SyncLiteSubscription）
在 `grpc.rs` 均有实现，另有 admin 侧方法；5.x 矩阵 7/7。

## 2. 本轮对比后新增的校验（对齐 `msgCheck`/`msgContentCheck`）

| 规则 | RocketMQ 4.9.8 | mq-rust（R982 前） | 处理 |
|---|---|---|---|
| topic 长度 > 127 字节 | `MESSAGE_ILLEGAL` | 未校验 | **已补**（单发 + 批量） |
| properties 字符串 > 32 KiB | `MESSAGE_ILLEGAL` | 未校验 | **已补**（单发 + 批量逐条） |

实现位置：`crates/mq-broker/src/server.rs` 的 SEND_MESSAGE/V2 与 SEND_BATCH_MESSAGE 分支；
回归测试 `invalid_queue.rs::oversized_topic_and_properties_follow_rocketmq_limits`
（超长 topic、33KB properties 均被拒，连接随后仍可用）。

## 3. 已知行为差异（有意保留）

| 点 | RocketMQ 4.9.8 | mq-rust | 说明 |
|---|---|---|---|
| 负 queueId | 随机写队列 | 固定映射 queue 0 | 保证测试/重放确定性；正 queueId 才是客户端常规路径 |
| queueId 越界 | `SYSTEM_ERROR` | `MESSAGE_ILLEGAL` | R632 决定：4.9.8 客户端据 MESSAGE_ILLEGAL 快速失败且连接保持可用 |
| CQ 的 tag_hash | 写入 `tags.hashCode()` | R985 起一致（正常追加与修复均写入，空 tags=0） | 已对齐；标签过滤仍按 properties |
| 长轮询 | 真实挂起队列 | 上限 500ms 轮询（R2 文档已注明） | 避免任务被慢客户端长期占用 |
| offset 查询首启 | 空队列 `SUCCESS`+0，否则 `QUERY_NOT_FOUND` | R986 起一致 | 已对齐 |
| 消费者列表为空 | `SYSTEM_ERROR` | R986 起一致（此前空列表 SUCCESS） | 已对齐 |
| 心跳注册消费组 | 自动创建 `%RETRY%<group>` | R987 起一致 | 已对齐 |
| pull 未创建主题 | `TOPIC_NOT_EXIST` | R983 起一致（此前返回 PULL_NOT_FOUND） | 已对齐 |
| PULL_OFFSET_MOVED 审计 | 写 `RMQ_SYS_OFFSET_MOVED_EVENT` | R984 起一致（主节点写入 JSON 事件） | 已对齐 |
| 消息体大小上限 | 批量 4 MiB（`checkMessages`） | 批量已强制 4 MiB（R983）；单发与上游一致由客户端限制 | 已对齐 |

## 4. 下一轮（R984）

1. 对齐 PULL_OFFSET_MOVED 的 RMQ_SYS_OFFSET_MOVED_EVENT 事件消息；
2. 评估 CQ tag_hash 是否需要与 tagsCode 一致（若 console/查询依赖）；
3. 继续用矩阵/压测验证对比结论。
