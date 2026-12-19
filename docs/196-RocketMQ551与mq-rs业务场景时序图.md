# RocketMQ 5.5.1 与 mq-rs 业务场景：时序图

> 版本：mq-rs **2.19.76**（2026-12-19）  
> 配套：
> - 逻辑流程图：[docs/187](187-RocketMQ551与mq-rs业务场景逻辑流程图.md)；
> - 业务/数据流程图：[docs/195](195-RocketMQ551与mq-rs业务流程图数据流程图.md)；
> - 源码：`rocketmq-5.5.1/proxy/.../grpc/v2`、broker、remoting；mq-rs
>   `grpc.rs`、`server.rs`、`store/`、`mq-store`。
>
> 每个场景给出 RocketMQ 5.5.1 与 mq-rs 两条时序；箭头表示调用/响应方向。

## 1. gRPC SendMessage

```mermaid
sequenceDiagram
  participant C as Producer
  participant P as Proxy SendMessageActivity
  participant V as GrpcValidator/属性构建
  participant B as Broker MessageStore
  C->>P: SendMessageRequest(messages)
  P->>V: 校验 topic/body/属性/类型
  alt 校验失败
    V-->>P: GrpcProxyException
    P-->>C: SendMessageResponse(Status, entries=[])
  else 通过
    P->>B: 写入消息
    B-->>P: SendResult/offset
    P-->>C: SendMessageResponse(Status, entries)
  end
```

```mermaid
sequenceDiagram
  participant C as Producer
  participant S as mq-rs MessagingSvc
  participant V as grpc_validate_* 
  participant B as BrokerStore
  C->>S: SendMessageRequest(messages)
  S->>V: topic/group/send_message/type 校验
  alt 校验失败
    V-->>S: error/code
    S-->>C: SendMessageResponse(顶层 Status, entries=[])
  else 通过
    S->>B: append / append_batch
    B-->>S: StoredMessage/entries
    S-->>C: SendMessageResponse(Status, entries)
  end
```

## 2. gRPC ReceiveMessage / POP

```mermaid
sequenceDiagram
  participant C as Consumer
  participant P as Proxy ReceiveMessageActivity
  participant G as Settings/Validator
  participant B as Broker PopMessageProcessor
  C->>P: ReceiveMessageRequest(group,topic,filter,invisible)
  P->>G: pollingTime / topic/group / invisible / filter
  G-->>P: 校验结果/错误
  P->>B: POP（long polling、队列选择、lease）
  B-->>P: 消息、attempt、租约或空
  P-->>C: ReceiveMessageResponse 流
```

```mermaid
sequenceDiagram
  participant C as Consumer
  participant S as mq-rs MessagingSvc
  participant T as BrokerStore/内存状态
  C->>S: ReceiveMessageRequest
  S->>S: pollingTime/topic/group/invisible/filter 校验
  S->>T: read 队列 + offset
  T-->>S: StoredMessage 候选
  S->>S: matches_grpc_filter/invisible/attempt/DLQ
  S-->>C: ReceiveMessageResponse 流（消息/空批次）
```

## 3. gRPC ACK / ChangeInvisibleDuration

```mermaid
sequenceDiagram
  participant C as Consumer
  participant P as Proxy Ack/ChangeActivity
  participant L as Lease/Offset 状态
  C->>P: AckMessageRequest(receipt_handle)
  P->>L: 解析 receipt、移除 lease、确认 offset
  L-->>P: entries/Status
  P-->>C: AckMessageResponse
  C->>P: ChangeInvisibleDurationRequest(receipt, duration)
  P->>P: 校验 0..12h
  P->>L: 查找 active lease 并更新到期时间
  L-->>P: 成功/失败
  P-->>C: ChangeInvisibleDurationResponse(Status, receipt_handle)
```

```mermaid
sequenceDiagram
  participant C as Consumer
  participant S as mq-rs MessagingSvc
  participant T as invisible/acked/offset
  C->>S: AckMessageRequest
  S->>T: decode_receipt / 清理旧 lease / mark_acked_and_advance
  T-->>S: entry 结果
  S-->>C: AckMessageResponse(entries, 顶层 Status)
  C->>S: ChangeInvisibleDurationRequest
  S->>T: 查找 InvisibleEntry lease
  T-->>S: 更新 visible_at 或 None
  S-->>C: ChangeInvisibleDurationResponse
```

## 4. gRPC EndTransaction

```mermaid
sequenceDiagram
  participant C as Producer
  participant P as Proxy EndTransactionActivity
  participant T as TransactionProcessor
  participant B as Broker Half/CommitLog
  C->>P: EndTransactionRequest(topic,txId,msgId,resolution)
  P->>P: validateTopic / txId 非空
  P->>T: endTransaction(status)
  T->>B: oneway NOT_TYPE/COMMIT/ROLLBACK
  B-->>T: result/null
  T-->>P: future complete
  P-->>C: EndTransactionResponse(OK)
```

```mermaid
sequenceDiagram
  participant C as Producer
  participant S as mq-rs MessagingSvc
  participant H as BrokerStore half 表
  C->>S: EndTransactionRequest
  S->>S: grpc_validate_topic / transaction_id
  alt COMMIT
    S->>H: commit_half
    H-->>S: StoredMessage/None
  else ROLLBACK
    S->>H: rollback_half
    H-->>S: bool
  else UNKNOWN
    S->>H: find_half
    H-->>S: Some/None
  end
  S-->>C: EndTransactionResponse(Status)
```

## 5. gRPC QueryRoute / QueryAssignment

```mermaid
sequenceDiagram
  participant C as Client
  participant P as Proxy RouteActivity
  participant R as TopicRouteData/TopicMessageType
  participant A as Assignment
  C->>P: QueryRouteRequest(topic)
  P->>P: validateTopic
  P->>R: 获取 route 与消息类型
  R-->>P: queueData/queueNums/perm
  P-->>C: QueryRouteResponse(queues,acceptMessageTypes)
  C->>P: QueryAssignmentRequest(topic,group)
  P->>P: validateTopic/validateConsumerGroup
  P->>A: AVG/AVG_BY_CIRCLE/广播/FIFO 分配
  A-->>P: assignments
  P-->>C: QueryAssignmentResponse
```

```mermaid
sequenceDiagram
  participant C as Client
  participant S as mq-rs MessagingSvc
  participant T as BrokerStore/ClientEntry
  C->>S: QueryRouteRequest/QueryAssignmentRequest
  S->>S: grpc_validate_topic/group
  S->>T: topic_message_type/topic_perm/topic_queue_nums/FIFO/客户端
  T-->>S: 队列、权限、消息类型、分配输入
  S-->>C: QueryRouteResponse/QueryAssignmentResponse
```

## 6. Telemetry / Heartbeat / NotifyClientTermination

```mermaid
sequenceDiagram
  participant C as Client
  participant P as Proxy ClientActivity
  participant G as SettingsManager/Managers
  C->>P: Telemetry Settings(Publishing/Subscription)
  P->>P: 校验 topic/group/filter
  P->>G: registerProducer/registerConsumer/updateSettings
  P-->>C: Settings(server 覆盖)
  C->>P: Heartbeat(group,clientType)
  P->>G: 更新 channel/lastSeen/订阅
  P-->>C: HeartbeatResponse
  C->>P: NotifyClientTermination
  P->>G: removeSettings/unregister/清理 Lite
  P-->>C: NotifyClientTerminationResponse
```

```mermaid
sequenceDiagram
  participant C as Client
  participant S as mq-rs MessagingSvc
  participant T as client_settings/ClientEntry/store
  C->>S: TelemetryCommand(Settings)
  S->>S: client_type/pub_sub/topic/group/filter 校验
  S->>T: register_producer/set_client_subscriptions/保存 Settings
  S-->>C: 回显 Settings
  C->>S: Heartbeat
  S->>T: 更新 ClientEntry/group/producer
  S-->>C: HeartbeatResponse
  C->>S: NotifyClientTermination
  S->>T: remove_client_subscriptions/unregister/lite COMPLETE_REMOVE
  S-->>C: NotifyClientTerminationResponse
```

## 7. Lite 订阅 / LMQ / POP_LITE / ACK_LITE

```mermaid
sequenceDiagram
  participant C as Lite Consumer
  participant P as Proxy/LiteSubscriptionService
  participant R as LiteSubscriptionRegistry
  participant B as Broker LMQ
  C->>P: SyncLiteSubscription(action,liteTopicSet)
  P->>P: 校验 group/lite/quota/consume.enable
  P->>R: add/remove/complete subscription
  R-->>P: client/group 订阅状态
  P-->>C: SyncLiteSubscriptionResponse
  C->>B: POP_LITE(%LMQ%$bind$lite)
  B-->>C: Lite 消息 + receipt
  C->>B: ACK_LITE(receipt)
```

```mermaid
sequenceDiagram
  participant C as Lite Consumer
  participant S as mq-rs MessagingSvc
  participant T as lite_subscriptions/lite_client_subscriptions
  participant B as BrokerStore
  C->>S: SyncLiteSubscription
  S->>S: group/lite/action/consume.enable/配额校验
  S->>T: 更新 client 分 bind 集合 → 组并集
  S-->>C: SyncLiteSubscriptionResponse
  C->>B: 发送 Lite 消息
  B-->>C: %LMQ%$bind$lite 队列
  C->>S: ReceiveMessage(Lite)
  S->>B: 读取 LMQ 队列 + lease
  S-->>C: 消息/lease
  C->>S: AckMessage
```

## 8. Remoting SendMessage

```mermaid
sequenceDiagram
  participant C as 4.x Producer
  participant B as Broker SendMessageProcessor
  participant S as MessageStore
  C->>B: SEND_MESSAGE / SEND_MESSAGE_V2
  B->>B: ACL/只读/topic/queueId/property 校验
  B->>S: appendMessage
  S-->>B: putMessageResult
  B-->>C: RemotingCommand(SEND_OK/错误码)
```

```mermaid
sequenceDiagram
  participant C as 4.x Producer
  participant B as mq-rs server.rs
  participant S as BrokerStore
  C->>B: SEND_MESSAGE/SEND_MESSAGE_V2/BATCH
  B->>B: ACL/只读/写权限/属性/queueId 校验
  B->>S: append / append_batch
  S-->>B: StoredMessage/offset
  B-->>C: RemotingCommand(SUCCESS/错误码)
```

## 9. Remoting Pull/POP 与消息请求模式

```mermaid
sequenceDiagram
  participant C as 4.x Consumer
  participant B as Broker Consumer/Pop Processor
  participant O as Offset/SubscriptionTable
  C->>B: QUERY_ASSIGNMENT
  B->>O: 读取 group 模式/订阅
  O-->>B: messageRequestMode/队列
  B-->>C: MessageQueueAssignment
  C->>B: SET_MESSAGE_REQUEST_MODE
  B->>O: 保存模式
  B-->>C: OK
  C->>B: PULL_MESSAGE / POP_MESSAGE
  B->>O: offset/队列/lease
  O-->>B: 消息/偏移
  B-->>C: Pull/POP 响应
```

```mermaid
sequenceDiagram
  participant C as 4.x Consumer
  participant B as mq-rs server.rs
  participant S as BrokerStore
  C->>B: QUERY_ASSIGNMENT
  B->>S: 读取 messageRequestMode/FIFO/consumerIds
  B-->>C: MessageQueueAssignments
  C->>B: SET_MESSAGE_REQUEST_MODE
  B->>S: 校验 group 并保存模式
  B-->>C: SUCCESS
  C->>B: PULL_MESSAGE / POP_MESSAGE
  B->>S: offset/队列/lease/过滤
  S-->>B: 消息/偏移
  B-->>C: Pull/POP 响应
```

## 10. Remoting Heartbeat / Unregister

```mermaid
sequenceDiagram
  participant C as Client
  participant B as Broker Heartbeat/Unregister Processor
  participant M as Consumer/Producer Manager
  C->>B: HEART_BEAT(consumer/producer data)
  B->>M: 注册客户端/订阅/创建重试主题
  M-->>B: 状态
  B-->>C: HEART_BEAT 响应
  C->>B: UNREGISTER_CLIENT
  B->>M: 移除 producer/consumer channel 与组信息
  M-->>B: 变更消费组
  B-->>C: OK
```

```mermaid
sequenceDiagram
  participant C as Client
  participant B as mq-rs server.rs
  participant S as BrokerStore
  C->>B: HEART_BEAT
  B->>S: register_consumer_addr/consumer_meta/set_client_subscriptions
  B->>S: 创建 %RETRY%group + producer 注册
  B-->>C: HEART_BEAT 响应(409)
  C->>B: UNREGISTER_CLIENT
  B->>S: unregister_client/remove_client_subscriptions/release locks
  B-->>C: UNREGISTER 响应
```

## 11. 重试 / DLQ

```mermaid
sequenceDiagram
  participant C as Consumer
  participant B as Broker POP/ResultFilter
  participant D as DLQ Topic
  C->>B: POP 拉取
  B->>B: attempt/lease；过滤 RETRY/TO_DLQ
  alt 超过最大尝试次数
    B->>D: 写 %DLQ%group
    B->>B: 标记原消息已处理、推进 offset
  else 未超限
    B-->>C: 消息/重试租约
  end
  C->>B: ACK 或租约到期
```

```mermaid
sequenceDiagram
  participant C as Consumer
  participant S as mq-rs MessagingSvc
  participant T as delivery_attempts/invisible/DLQ
  C->>S: ReceiveMessage
  S->>T: attempt + lease 检查
  alt attempt >= maxAttempts
    S->>T: write_dead_letter(%DLQ%group)
    T-->>S: 成功/失败
    S->>T: 成功移除 attempt + advance_commit；失败恢复 acked
  else 未超限
    S-->>C: 消息 + lease
  end
```

## 12. 消息落盘、CQ 与索引

```mermaid
sequenceDiagram
  participant A as Send Handler
  participant L as CommitLog
  participant R as Reput/CQ/Index
  A->>L: appendMessage
  L-->>A: offset
  A->>R: reput 生成 CQ/IndexFile
  R-->>A: CQ/索引就绪
  A-->>A: notify 消费者（长轮询/异步）
```

```mermaid
sequenceDiagram
  participant A as append_internal
  participant L as sharded CommitLog
  participant Q as Queue/CQ
  participant I as IndexFile/index_log/sharded by_id
  A->>L: encode + append_buffered
  L-->>A: physical_offset
  A->>Q: queue_offset、CQ 20B entry
  A->>I: by_id 分片插入、index_file/index_log
  A-->>A: notify_waiters，返回 StoredMessage
```

## 13. Topic / Group 管理

```mermaid
sequenceDiagram
  participant A as Admin Client
  participant B as Broker AdminBrokerProcessor
  participant C as Topic/Group Config Manager
  A->>B: UPDATE_AND_CREATE_TOPIC / SUBSCRIPTION_GROUP
  B->>B: 校验名称/权限/attributes
  B->>C: 持久化配置并注册路由
  C-->>B: OK
  B-->>A: SUCCESS
  A->>B: DELETE_TOPIC / DELETE_SUBSCRIPTION_GROUP
  B->>C: 清理路由/位点/订阅
  B-->>A: SUCCESS
```

```mermaid
sequenceDiagram
  participant A as Admin Client
  participant B as mq-rs server.rs
  participant C as BrokerStore admin_meta
  A->>B: UPDATE_AND_CREATE_TOPIC / GROUP
  B->>B: ACL admin + 解析 perm/attributes/queue 信息
  B->>C: 持久化 topic/group 配置
  C-->>B: OK
  B-->>A: SUCCESS
  A->>B: DELETE_* / LIST_* / GET_ALL_TOPIC_CONFIG
  B->>C: 清理或读取配置
  C-->>B: 数据
  B-->>A: 响应
```

## 14. 对照结论

- 四类业务图覆盖：逻辑图 docs/187、业务/数据图 docs/195、时序图本文；
- 时序中的异步/长轮询、批量合并、lease/retry/DLQ 与状态清理均对应 5.5.1 业务语义；
- 已知剩余差异见 docs/187 第 14 节及 docs/195 注记。
