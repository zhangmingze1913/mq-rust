# RocketMQ 5.5.1 与 mq-rs 业务场景：业务流程图与数据流程图

> 版本：mq-rs **2.19.76**（2026-12-19）  
> 配套文档：
> - 逻辑流程图：[docs/187](187-RocketMQ551与mq-rs业务场景逻辑流程图.md)（13 个场景，各含 RocketMQ 5.5.1 / mq-rs 逻辑图）；
> - 时序图：[docs/196](196-RocketMQ551与mq-rs业务场景时序图.md)；
> - 对照源码：`rocketmq-5.5.1/proxy/.../grpc/v2`、broker/store、remoting；
> - mq-rs：`crates/mq-broker/src/grpc.rs`、`server.rs`、`store/`、`crates/mq-store/src/`。
>
> 本文每个场景给出两张图：**业务流程图**（参与者/业务动作/结果）和
> **数据流程图**（请求数据→处理→存储/响应数据）。每张图内并列 RocketMQ 5.5.1
> 与 mq-rs 两侧；差异注记标出实现位置。

## 0. 四类图覆盖矩阵

| # | 场景 | 逻辑流程图 | 业务流程图 | 数据流程图 | 时序图 |
|---|---|---|---|---|---|
| 1 | gRPC SendMessage | docs/187 §1 | 本文 §1 | 本文 §1 | docs/196 §1 |
| 2 | gRPC ReceiveMessage / POP | docs/187 §2 | 本文 §2 | 本文 §2 | docs/196 §2 |
| 3 | gRPC ACK / ChangeInvisibleDuration | docs/187 §3 | 本文 §3 | 本文 §3 | docs/196 §3 |
| 4 | gRPC EndTransaction | docs/187 §4 | 本文 §4 | 本文 §4 | docs/196 §4 |
| 5 | gRPC QueryRoute / QueryAssignment | docs/187 §5 | 本文 §5 | 本文 §5 | docs/196 §5 |
| 6 | Telemetry / Heartbeat / Terminate | docs/187 §6 | 本文 §6 | 本文 §6 | docs/196 §6 |
| 7 | Lite 订阅 / LMQ / POP_LITE / ACK_LITE | docs/187 §7 | 本文 §7 | 本文 §7 | docs/196 §7 |
| 8 | Remoting SendMessage | docs/187 §8 | 本文 §8 | 本文 §8 | docs/196 §8 |
| 9 | Remoting Pull/POP 与请求模式 | docs/187 §9 | 本文 §9 | 本文 §9 | docs/196 §9 |
| 10 | Remoting Heartbeat / Unregister | docs/187 §10 | 本文 §10 | 本文 §10 | docs/196 §10 |
| 11 | 重试 / DLQ | docs/187 §11 | 本文 §11 | 本文 §11 | docs/196 §11 |
| 12 | 消息落盘、CQ 与索引 | docs/187 §12 | 本文 §12 | 本文 §12 | docs/196 §12 |
| 13 | Topic / Group 管理 | docs/187 §13 | 本文 §13 | 本文 §13 | docs/196 §13 |

---

## 1. gRPC SendMessage

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RP["生产者"] --> RA["Proxy SendMessageActivity"]
    RA --> RV{"topic/body/property/类型校验"}
    RV -->|失败| RE["返回错误 Status，无 entries"]
    RV -->|通过| RB["Broker MessageStore 写入"]
    RB --> RO["返回 SendMessageResponse(entries)"]
  end
  subgraph MQR["mq-rs"]
    MP["生产者"] --> MA["MessagingSvc::send_message"]
    MA --> MV{"grpc_validate_topic / send_message / message type"}
    MV -->|失败| ME["返回顶层 Status，无 entries"]
    MV -->|通过| MB["BrokerStore.append / append_batch"]
    MB --> MO["返回 SendMessageResponse(entries)"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["SendMessageRequest"] --> R2["buildMessageProperty：官方系统属性、GZIP、事务、延迟、tag/keys"]
    R2 --> R3["MessageExt / CommitLog 记录"]
    R3 --> R4["ConsumeQueue + IndexFile"]
    R4 --> R5["SendMessageResponse：Status + entries"]
  end
  subgraph MQR["mq-rs"]
    M1["SendMessageRequest"] --> M2["grpc_validate_send_message + 官方属性映射"]
    M2 --> M3["StoredMessage → sharded CommitLog frame"]
    M3 --> M4["CQ 20B entry + IndexFile/index_log + by_id 分片索引"]
    M4 --> M5["SendMessageResponse：Status + entries"]
  end
```

**注记**：5.5.1 的校验失败与写入失败都回到顶层 Status，entries 为空；mq-rs 在 `send_message` 中保持同一语义。消息体、属性键、GZIP 标记、事务/延迟/Timer 属性均按 5.5.1 映射。

---

## 2. gRPC ReceiveMessage / POP

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RC["消费者"] --> RPX["Proxy ReceiveMessageActivity"]
    RPX --> RV["校验 topic/group、invisible、filter、polling"]
    RV -->|失败| RE["返回错误 Status"]
    RV -->|通过| RPOP["Broker POP：跨队列、lease、attempt、TO_DLQ"]
    RPOP --> RMSG["返回消息/不可见时间/attempt/lease"]
    RMSG --> RACK["消费者后续 ACK 或超时重投"]
  end
  subgraph MQR["mq-rs"]
    MC["消费者"] --> MPX["MessagingSvc::receive_message"]
    MPX --> MV["校验 topic/group、invisible、filter、polling"]
    MV -->|失败| ME["返回错误 Status"]
    MV -->|通过| MPOP["store 读队列 + invisible/acked/attempt + filter"]
    MPOP --> MMSG["返回消息/lease/attempt，或空批次"]
    MMSG --> MACK["消费者后续 ACK 或超时重投"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["ReceiveMessageRequest(group,topic,filter,batch,invisible,autoRenew)"]
    R1 --> R2["Settings(fifo,maxAttempts) + TopicRoute/TopicMessageType"]
    R2 --> R3["Broker POP：group offset + PopMessageResultFilter"]
    R3 --> R4["StoredMessage + lease/invisible/attempt 状态"]
    R4 --> R5["ReceiveMessageResponse 流（消息或 Status）"]
  end
  subgraph MQR["mq-rs"]
    M1["ReceiveMessageRequest"]
    M1 --> M2["Settings(fifo,maxAttempts) + ClientEntry + store 队列"]
    M2 --> M3["store.read + invisible/acked/attempt + matches_grpc_filter"]
    M3 --> M4["StoredMessage + InvisibleEntry lease + attempt 计数"]
    M4 --> M5["ReceiveMessageResponse 流（消息、空批次或 Status）"]
  end
```

**注记**：mq-rs 的 POP 语义在 broker 进程内实现；`autoRenew` 使用 60s 默认 invisible，`maxAttempts` 达上限写 `%DLQ%<group>` 并推进 offset。

---

## 3. gRPC ACK / ChangeInvisibleDuration

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["消费者 ACK"] --> RV["校验 topic/group + receipt"]
    RV -->|失败| RE["INVALID_RECEIPT_HANDLE"]
    RV -->|通过| RC["移除 lease，确认 offset"]
    RC --> RO["ACK 响应"]
    CI["ChangeInvisibleDuration"] --> CV["校验 duration 0..12h + lease"]
    CV -->|失败| CE["ILLEGAL_INVISIBLE_TIME / 无 active lease 错误"]
    CV -->|通过| CU["更新 lease 到期时间"]
  end
  subgraph MQR["mq-rs"]
    MA["消费者 ACK"] --> MV["grpc_validate_topic/group + decode_receipt"]
    MV -->|失败| ME["entry 错误 / 顶层错误"]
    MV -->|通过| MC["清理 stale lease，mark_acked_and_advance"]
    MC --> MO["ACK 响应：entries + 汇总 Status"]
    MI["ChangeInvisibleDuration"] --> MIV["校验 duration、查找 active lease"]
    MIV -->|失败| MIE["ILLEGAL_INVISIBLE_TIME / 顶层 InternalServerError"]
    MIV -->|通过| MU["更新 InvisibleEntry.visible_at"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["AckMessageRequest / ChangeInvisibleDurationRequest"]
    R1 --> R2["receipt_handle → group/topic/queue/offset"]
    R2 --> R3["invisible lease / acked / group offset"]
    R3 --> R4["AckMessageResponse / ChangeInvisibleDurationResponse"]
  end
  subgraph MQR["mq-rs"]
    M1["AckMessageRequest / ChangeInvisibleDurationRequest"]
    M1 --> M2["decode_receipt(group,topic,queue,offset)"]
    M2 --> M3["invisible/acked/offset 表 + mark_acked_and_advance"]
    M3 --> M4["entries/Status 响应；ChangeInvisible 返回原 receipt_handle"]
  end
```

---

## 4. gRPC EndTransaction

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["事务生产者 endTransaction"] --> RV["校验 topic、transactionId"]
    RV -->|失败| RE["ILLEGAL_TOPIC / INVALID_TRANSACTION_ID"]
    RV -->|通过| RC{"resolution"}
    RC -->|COMMIT| RCOM["Broker 提交 half message"]
    RC -->|ROLLBACK| RROL["Broker 回滚 half message"]
    RC -->|UNKNOWN| RNO["one-way NOT_TYPE，half 保持 pending"]
    RCOM --> RO["返回 OK"]
    RROL --> RO
    RNO --> RO
  end
  subgraph MQR["mq-rs"]
    MA["事务生产者 endTransaction"] --> MV["grpc_validate_topic + transactionId 非空"]
    MV -->|失败| ME["ILLEGAL_TOPIC / INVALID_TRANSACTION_ID"]
    MV -->|通过| MC{"resolution"}
    MC -->|COMMIT| MCOM["store.commit_half"]
    MC -->|ROLLBACK| MROL["store.rollback_half"]
    MC -->|UNKNOWN| MNO["find_half 存在 → OK 且保持 pending；否则 NotFound"]
    MCOM --> MO["返回 Status"]
    MROL --> MO
    MNO --> MO
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["EndTransactionRequest(topic,transactionId,messageId,resolution)"]
    R1 --> R2["TransactionService 查找事务数据"]
    R2 --> R3["Broker half message / commitlog"]
    R3 --> R4["提交或回滚的最终消息 + EndTransactionResponse Status"]
  end
  subgraph MQR["mq-rs"]
    M1["EndTransactionRequest"]
    M1 --> M2["store.half 表：find_half / commit_half / rollback_half"]
    M2 --> M3["half StoredMessage → 原 topic commitlog 或丢弃"]
    M3 --> M4["EndTransactionResponse Status"]
  end
```

**注记**：2.19.72 起 UNKNOWN resolution 在 half 存在时返回 OK、不改变状态；不存在返回 NOT_FOUND，对齐 5.5.1 one-way NOT_TYPE。

---

## 5. gRPC QueryRoute / QueryAssignment

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["客户端 QueryRoute / QueryAssignment"] --> RV["校验 topic（assignment 同时校验 group）"]
    RV -->|失败| RE["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    RV -->|通过| RC["读取 TopicRouteData / TopicMessageType / 消费组模式"]
    RC --> RA2["按权限、队列数、AVG/AVG_BY_CIRCLE 生成响应"]
    RA2 --> RO["QueryRouteResponse / QueryAssignmentResponse"]
  end
  subgraph MQR["mq-rs"]
    MA["客户端 QueryRoute / QueryAssignment"] --> MV["grpc_validate_topic / group"]
    MV -->|失败| ME["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    MV -->|通过| MC["store.topic_message_type / topic_perm / group 属性 / ClientEntry"]
    MC --> MA2["queues_of + 分配策略生成响应"]
    MA2 --> MO["QueryRouteResponse / QueryAssignmentResponse"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["QueryRoute/QueryAssignmentRequest"] --> R2["TopicConfig：perm、readQueueNums、writeQueueNums、message.type"]
    R2 --> R3["MessageQueue + QueueAssignment 分配结果"]
    R3 --> R4["Response：topic/broker/queue/permission/acceptMessageTypes"]
  end
  subgraph MQR["mq-rs"]
    M1["QueryRoute/QueryAssignmentRequest"] --> M2["store.topic_perm/topic_message_type + topic_queue_nums"]
    M2 --> M3["queues_of：permission + accept types；ClientEntry/FIFO 属性"]
    M3 --> M4["Response：队列与 assignment；未知策略空分配"]
  end
```

**对齐说明（2.19.79）**：mq-rs 持久化 per-topic `readQueueNums/writeQueueNums`；
gRPC QueryRoute/QueryAssignment 与 Remoting QueryAssignment 均按 5.5.1 的权限分组顺序
（read-only → write-only → read-write → none）生成队列；admin topic 配置返回 per-topic 数量。

---

## 6. Telemetry / Heartbeat / NotifyClientTermination

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RC["客户端打开 Telemetry"] --> RS["发送 Settings（Publishing/Subscription）"]
    RS --> RV["校验 topic/group/filter；注册 producer/consumer"]
    RV --> RH["心跳续约、更新客户端通道"]
    RH --> RN["NotifyClientTermination"]
    RN --> RCL["移除 Settings、注销客户端、清理订阅"]
  end
  subgraph MQR["mq-rs"]
    MC["客户端打开 Telemetry"] --> MS["发送 Settings（Publishing/Subscription）"]
    MS --> MV["校验 topic/group/filter；注册 producer/订阅所有权"]
    MV --> MH["心跳更新 ClientEntry、group、producer 注册"]
    MH --> MN["NotifyClientTermination"]
    MN --> MCL["移除 Settings、订阅所有权、client 记录与 lite 订阅"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["TelemetryCommand/Settings"] --> R2["GrpcClientSettingsManager + Channel/Consumer/Producer 注册表"]
    R2 --> R3["Heartbeat 更新 channel/lastSeen"]
    R3 --> R4["NotifyTermination → 移除 client/settings"]
  end
  subgraph MQR["mq-rs"]
    M1["TelemetryCommand/Settings"] --> M2["client_settings/client_types/client_request_timeouts"]
    M2 --> M3["ClientEntry/消费者/生产者映射 + client_subscription_owners"]
    M3 --> M4["NotifyTermination → 清理 settings/client/订阅/lite"]
  end
```

**注记**：mq-rs 对 subscription 过滤表达式做 SQL 空校验、按 `(clientId, group)` 维护订阅所有者；Remoting HEART_BEAT 复用同一所有者清理机制。5.5.1 全局 `validateContext` 要求 `x-mq-client-id` 非空，mq-rs 部分 RPC 仍兼容缺失 metadata。

---

## 7. Lite 订阅 / LMQ / POP_LITE / ACK_LITE

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["Lite 消费者"] --> RS["SyncLiteSubscription：ADD/REMOVE/COMPLETE"]
    RS --> RV["校验 group/lite topic/配额/consume.enable"]
    RV --> RG["更新 client2Subscription、lmqName 集合、组订阅"]
    RP["发送 Lite 消息"] --> RL["LMQ：%LMQ%$bind$lite"]
    RL --> RPO["POP_LITE 读取 LMQ，ACK_LITE 推进位点"]
    RG --> RPO
  end
  subgraph MQR["mq-rs"]
    MA["Lite 消费者"] --> MS["SyncLiteSubscription：ADD/REMOVE/COMPLETE"]
    MS --> MV["校验 group/lite topic/配额/consume.enable"]
    MV --> MG["store：client 分 bind 集合 → 组 (group,bind) 并集"]
    MP["发送 Lite 消息"] --> ML["mq-lite encode_lite_lmq_topic：%LMQ%$bind$lite"]
    ML --> MPO["receive_message 读取 LMQ，ACK 推进位点"]
    MG --> MPO
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["lite bind topic + liteTopicSet"] --> R2["LiteSubscriptionRegistry：client2Subscription/lmqNameSet"]
    R2 --> R3["liteTopic2Group：lmqName → ClientGroup"]
    R3 --> R4["LMQ 消费队列与 group/lite offset"]
  end
  subgraph MQR["mq-rs"]
    M1["lite bind topic + liteTopicSet"] --> M2["lite_client_subscriptions：clientId → bind → lite 集合"]
    M2 --> M3["lite_subscriptions：group/bind → lite 并集"]
    M3 --> M4["LMQ 队列 CQ/offset 与 ACK 状态"]
  end
```

**注记**：2.19.73 起同一 client 切换 bind 时按请求 bind 保存 lite 集合，COMPLETE_REMOVE 清理全部 bind。

---

## 8. Remoting SendMessage

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RP["4.x Producer"] --> RS["SEND_MESSAGE / SEND_MESSAGE_V2"]
    RS --> RV["Broker ACL/只读/topic/queue 校验"]
    RV -->|失败| RE["返回错误码"]
    RV -->|通过| RW["写入 MessageStore"]
    RW --> RO["返回 SEND_OK / 响应码"]
  end
  subgraph MQR["mq-rs"]
    MP["4.x Producer"] --> MS["server.rs SEND_MESSAGE / SEND_MESSAGE_V2 / BATCH"]
    MS --> MV["ACL、只读、topic 写权限、属性/queueId 校验"]
    MV -->|失败| ME["返回错误码"]
    MV -->|通过| MW["BrokerStore.append / append_batch"]
    MW --> MO["返回 SUCCESS/NO_PERMISSION 等"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["RemotingCommand extFields + body"] --> R2["MessageExt 属性/系统标记"]
    R2 --> R3["CommitLog + ConsumeQueue + IndexFile"]
    R3 --> R4["RemotingCommand 响应码/remark"]
  end
  subgraph MQR["mq-rs"]
    M1["RemotingCommand extFields + body"] --> M2["StoredMessage + 官方属性键"]
    M2 --> M3["sharded CommitLog + CQ + IndexFile/index_log"]
    M3 --> M4["RemotingCommand 响应码/remark"]
  end
```

**差异注记**：mq-rs 对 topic read-only 保留显式 `NO_PERMISSION` 拒绝（R799）；5.5.1 broker 普通发送的 perm 检查与 4.x 兼容行为存在细节差异。

---

## 9. Remoting Pull/POP 与消息请求模式

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["4.x Consumer"] --> RQ["QUERY_ASSIGNMENT"]
    RQ --> RM["读取 SubscriptionGroup.messageRequestMode（默认 PULL）"]
    RS["SET_MESSAGE_REQUEST_MODE"] --> RP["校验 group 存在，持久化模式"]
    RPULL["PULL_MESSAGE"] --> RV["按 group/topic/offset 长轮询"]
    RPOP["POP_MESSAGE"] --> RV2["按 group 模式分配队列、租约与重试"]
  end
  subgraph MQR["mq-rs"]
    MA["4.x Consumer"] --> MQ["QUERY_ASSIGNMENT"]
    MQ --> MM["store 读取 messageRequestMode（默认 PULL；RETRY 强制 PULL）"]
    MS["SET_MESSAGE_REQUEST_MODE"] --> MP["校验 group 存在并保存"]
    MPULL["PULL_MESSAGE"] --> MV["按 group/topic/offset 读取与过滤"]
    MPOP["POP_MESSAGE"] --> MV2["popShareQueueNum、lease/attempt 过滤"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["group/topic/queueId/offset/mode"] --> R2["SubscriptionGroup + offset table"]
    R2 --> R3["MessageExt/MessageQueueAssignment"]
    R3 --> R4["Pull/POP/Assignment 响应"]
  end
  subgraph MQR["mq-rs"]
    M1["group/topic/queueId/offset/mode"] --> M2["group 属性 + offsets + consumerIds"]
    M2 --> M3["StoredMessage/MessageExt + queue assignment"]
    M3 --> M4["Pull/POP/Assignment 响应"]
  end
```

---

## 10. Remoting Heartbeat / Unregister

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RH["HEART_BEAT"] --> RR["注册 Consumer/Producer 与订阅数据"]
    RR --> RN["通知消费组变化"]
    RU["UNREGISTER_CLIENT"] --> RC["移除 producer/consumer channel，清理组信息"]
    RC --> RN2["通知消费组 consumerIds 变化"]
  end
  subgraph MQR["mq-rs"]
    MH["HEART_BEAT"] --> MR["register_consumer_addr/consumer_meta/set_client_subscriptions"]
    MR --> MN["创建 %RETRY%group；通知 consumerIds 变化"]
    MU["UNREGISTER_CLIENT"] --> MC["unregister_client + remove_client_subscriptions"]
    MC --> MN2["释放锁；通知 consumerIds 变化"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["HeartbeatData：clientID/consumerDataSet/producerDataSet"] --> R2["ConsumerManager/ProducerManager/订阅表"]
    R2 --> R3["consumerIds 变化通知；UNREGISTER 清理"]
  end
  subgraph MQR["mq-rs"]
    M1["HeartbeatData"] --> M2["consumers/consumer_addrs/consumer_meta/subscriptions/producers"]
    M2 --> M3["NOTIFY_CONSUMER_IDS_CHANGED；UNREGISTER 清理"]
  end
```

---

## 11. 重试 / DLQ

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["POP 拉取消息"] --> RB["占用 attempt；未 ACK 到期可重投"]
    RB --> RC{"超过最大尝试次数?"}
    RC -->|否| RD["正常投递/重试"]
    RC -->|是| RE["PopMessageResultFilter TO_DLQ → %DLQ%group"]
    RE --> RF["原消息标记已处理/推进位点"]
  end
  subgraph MQR["mq-rs"]
    MA["receive_message 读取消息"] --> MB["delivery_attempts 计数 + lease"]
    MB --> MC{"attempt >= maxAttempts?"}
    MC -->|否| MD["交付；到期后重投"]
    MC -->|是| ME["write_dead_letter → %DLQ%group"]
    ME --> MF["成功则移除 attempt、advance_commit；失败恢复 acked"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["group/topic/queue/offset + attempt"] --> R2["PopMessageResultFilter / retry topic"]
    R2 --> R3["DLQ 消息 + 原 offset 状态"]
  end
  subgraph MQR["mq-rs"]
    M1["delivery_attempts + invisible/acked"] --> M2["%DLQ%group 写入"]
    M2 --> M3["DLQ StoredMessage + group 位点"]
  end
```

---

## 12. 消息落盘、CQ 与索引

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["Broker 接收消息"] --> RB["CommitLog 追加"]
    RB --> RC["Reput 构建 ConsumeQueue 与 IndexFile"]
    RC --> RD["消息可被 Pull/POP、按 key/time 查询"]
    RB --> RE["同步/异步 flush"]
  end
  subgraph MQR["mq-rs"]
    MA["BrokerStore.append"] --> MB["分片 CommitLog + 线程本地 encode/frame"]
    MB --> MC["queue_offset + CQ append + IndexFile/index_log + 分片内存索引"]
    MC --> MD["内存队列可读、长轮询唤醒、管理查询"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["MessageExt"] --> R2["CommitLog record（含 TOTALSIZE/属性等）"]
    R2 --> R3["CQ 20B entry（phyOffset/msgSize/tagHash）"]
    R2 --> R4["IndexFile key/uniqKey/time"]
  end
  subgraph MQR["mq-rs"]
    M1["StoredMessage"] --> M2["CommitLog frame（MQR1 或 RocketMQ TOTALSIZE 格式）"]
    M2 --> M3["CQ 20B entry"]
    M2 --> M4["IndexFile + index_log + by_id 分片索引"]
    M2 --> M5["内存队列/offset/notify"]
  end
```

---

## 13. Topic / Group 管理

### 业务流程图

```mermaid
flowchart TD
  subgraph RMQ["RocketMQ 5.5.1"]
    RA["管理员"] --> RU["UPDATE_AND_CREATE_TOPIC / SUBSCRIPTION_GROUP"]
    RU --> RV["校验 topic/group/权限/attributes"]
    RV --> RP["持久化配置并注册路由"]
    RD["DELETE_*"] --> RC["清理配置/路由/位点/订阅"]
    RL["GET_ALL_* / LIST_*"] --> RR["返回配置/连接/在线状态"]
  end
  subgraph MQR["mq-rs"]
    MA["管理员"] --> MU["server.rs admin 请求"]
    MU --> MV["ACL admin + 校验 topic/group/perm/attributes"]
    MV --> MP["store 持久化 topic/group 配置到 admin_meta"]
    MD["DELETE_*"] --> MC["清理 store 配置/位点/订阅/CQ"]
    ML["gRPC admin ListSubscription/ListConsumerConnection"] --> MR["合并 gRPC/Remoting 客户端并返回"]
  end
```

### 数据流程图

```mermaid
flowchart LR
  subgraph RMQ["RocketMQ 5.5.1"]
    R1["TopicConfig/SubscriptionGroupConfig JSON"] --> R2["Broker 配置持久化 + 路由"]
    R2 --> R3["admin 响应/列表"]
  end
  subgraph MQR["mq-rs"]
    M1["request body/extFields"] --> M2["topic_perms/topic_message_types/admin_meta/group attributes"]
    M2 --> M3["路由与 admin 响应；delete 清理"]
  end
```

---

## 14. 对照结论

- **四类图现已覆盖**：逻辑流程图见 docs/187，业务/数据流程图见本文，时序图见 docs/196；
- 业务语义、协议字段、错误码与响应格式以 docs/187 与 docs/116 的对齐记录为准；
- 仍未消除的差异：per-topic read/write queue 数量、全局 `x-mq-client-id` 强制校验、少量顶层错误文案、单条 SEND 后物理索引回退扫描；这些差异均已在对应图中标记。
