# RocketMQ 5.5.1 与 mq-rs 业务场景逻辑流程图

> 版本：mq-rs **2.19.69**（2026-12-19）  
> 对照源码：`rocketmq-all-5.5.1/proxy/.../grpc/v2`、broker/store、remoting；  
> mq-rs：`crates/mq-broker/src/grpc.rs`、`server.rs`、`store/`、`crates/mq-store/src/`。  
> 每个场景给出 RocketMQ 5.5.1 与 mq-rs 两侧流程；虚线/注记标出实现位置和已知差异。  
> 同场景业务/数据流程图见 [docs/195](195-RocketMQ551与mq-rs业务流程图数据流程图.md)，
> 时序图见 [docs/196](196-RocketMQ551与mq-rs业务场景时序图.md)。  
> 流程图描述“当前版本”的行为，业务错误码、响应字段以对应 RPC 的 proto 为准。

## 0. 场景索引

| # | 场景 | RocketMQ 5.5.1 入口 | mq-rs 入口 |
|---|---|---|---|
| 1 | gRPC SendMessage | `SendMessageActivity` | `grpc.rs::send_message` |
| 2 | gRPC ReceiveMessage / POP | `ReceiveMessageActivity` | `grpc.rs::receive_message` |
| 3 | gRPC ACK / ChangeInvisibleDuration | `AckMessageActivity` / `ChangeInvisibleDurationActivity` | `grpc.rs::ack_message` / `change_invisible_duration` |
| 4 | gRPC EndTransaction | `EndTransactionActivity` | `grpc.rs::end_transaction` |
| 5 | gRPC QueryRoute / QueryAssignment | `RouteActivity` | `grpc.rs::query_route` / `query_assignment` |
| 6 | Telemetry / Heartbeat / ClientTermination | `ClientActivity`、`GrpcClientSettingsManager` | `grpc.rs::telemetry` / `heartbeat` / `notify_client_termination` |
| 7 | Lite 订阅 / LMQ / POP_LITE / ACK_LITE | `LiteSubscriptionActivity`、`LiteSubscriptionRegistryImpl` | `grpc.rs` + `store/subscriptions.rs` + `mq-lite` |
| 8 | Remoting SendMessage | `SendMessageProcessor` / `AbstractSendMessageProcessor` | `server.rs` SEND_MESSAGE / SEND_MESSAGE_V2 |
| 9 | Remoting Pull/POP 与消息请求模式 | broker `ConsumerManageProcessor`、`PopMessageProcessor` | `server.rs` PULL/POP/QUERY_ASSIGNMENT/SET_MESSAGE_REQUEST_MODE |
| 10 | Remoting Heartbeat / Unregister | `ClientManageProcessor` | `server.rs` HEART_BEAT / UNREGISTER_CLIENT |
| 11 | 重试 / DLQ | broker `PopMessageResultFilterImpl`、`SendMessageProcessor` | `grpc.rs` receive DLQ + `store` retry/DLQ |
| 12 | 消息落盘、CQ 与索引 | `CommitLog`、`ConsumeQueue`、`IndexFile` | `crates/mq-store` + `store/append.rs` |
| 13 | Topic / Group 管理 | broker `AdminBrokerProcessor` | `server.rs` 管理请求 + `store/admin.rs` |

---

## 1. gRPC SendMessage

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["接收 SendMessageRequest"] --> B{"messages 为空?"}
    B -->|是| E1["返回 MESSAGE_CORRUPTED，无 entries"]
    B -->|否| C["检查所有消息 topic 相同"]
    C -->|不同| E1
    C -->|相同| D["逐条校验 topic"]
    D -->|空/非法/系统 topic| E2["ILLEGAL_TOPIC，顶层 Status，entries 为空"]
    D -->|通过| F["buildMessageProperty：body/tag/keys/userProps/messageId"]
    F -->|校验失败| E3["对应错误码，顶层 Status，entries 为空"]
    F --> G["事务/延迟/消息组/lite/优先级属性映射到系统属性"]
    G --> H["校验 TopicMessageType 与消息类型匹配"]
    H -->|不匹配| E4["MESSAGE_PROPERTY_CONFLICT_WITH_TYPE"]
    H -->|通过| I["逐条写入 Broker MessageStore"]
    I --> J["组合 SendMessageResponse 顶层 Status + entries"]
    J --> K["返回客户端"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::send_message 接收请求"] --> M2{"ACL 配置时逐 topic 鉴权"}
    M2 -->|失败| MErr["返回 gRPC Status/PermissionDenied"]
    M2 -->|通过| M3{"messages 为空?"}
    M3 -->|是| M4["MESSAGE_CORRUPTED: no message to send"]
    M3 -->|否| M5["检查所有 topic 相同"]
    M5 -->|不同| M4
    M5 -->|相同| M6["grpc_validate_topic + grpc_validate_send_message"]
    M6 -->|失败| M7["顶层 Status，entries 为空"]
    M6 -->|通过| M8["grpc_send_message_type_name + topic_accepts_message_type"]
    M8 -->|冲突| M9["MESSAGE_PROPERTY_CONFLICT_WITH_TYPE"]
    M8 -->|通过| M10["构造 StoredMessage：官方属性键、GZIP 标记、事务/延迟"]
    M10 --> M11["store.append / append_batch 写入 commitlog+CQ+索引"]
    M11 --> M12["组合 SendMessageResponse：Status + entries"]
    M12 --> M13["返回客户端"]
```

**对齐/差异注记**
- 校验顺序、错误码、顶层 Status 与空 entries 语义按 5.5.1 `SendMessageActivity` 对齐；
- mq-rs 在 `grpc_validate_send_message` 中复刻 5.5.1 `GrpcValidator` 文案（tag、keys、message group、lite topic、延迟、事务恢复时间）；
- mq-rs 同时实现 topic 消息类型校验与官方属性映射；`grpc_validate_filter` 不用于 Send（避免与 FilterAPI 语义混淆）。

---

## 2. gRPC ReceiveMessage / POP

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["接收 ReceiveMessageRequest"] --> B["计算 pollingTime：long_polling_timeout 或 deadline-requestTimeout/2，clamp 5s..20s"]
    B --> C{"剩余 deadline 足够最小轮询?"}
    C -->|否| E1["ILLEGAL_POLLING_TIME 或 BAD_REQUEST"]
    C -->|是| D["validateTopicAndConsumerGroup"]
    D -->|失败| E2["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    D -->|通过| F{"autoRenew 且 enableProxyAutoRenew?"}
    F -->|是| G1["invisibleTime=默认 60s，跳过范围校验"]
    F -->|否| G2["校验 10s..12h，失败 ILLEGAL_INVISIBLE_TIME"]
    G1 --> H["FilterAPI.build 过滤表达式"]
    G2 --> H
    H -->|失败| E3["ILLEGAL_FILTER_EXPRESSION"]
    H -->|通过| I["向 broker 发起 POP（跨队列选择器）"]
    I --> J["broker PopMessageResultFilterImpl：重试/DLQ/TO_DLQ、lease、attempt"]
    J --> K["返回 ReceiveMessageResponse 流"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::receive_message"] --> M2["计算 polling 窗口并校验 deadline"]
    M2 -->|不足| M3["ILLEGAL_POLLING_TIME / BAD_REQUEST"]
    M2 -->|通过| M4["校验 topic/group"]
    M4 -->|失败| M5["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    M4 -->|通过| M6{"auto_renew?"}
    M6 -->|是| M7["invisible_for=60s，跳过范围校验"]
    M6 -->|否| M8["校验 10s..12h，分别返回 too small/too large 文案"]
    M7 --> M9["grpc_validate_filter：SQL 空表达式报错"]
    M8 --> M9
    M9 --> M10["按 topic/queue 或 Lite %LMQ% 选择读目标"]
    M10 --> M11["循环读 store，跳过 acked/invisible；FIFO 队头阻塞"]
    M11 --> M12["过滤表达式匹配；attempt>=maxAttempts 则写 DLQ 并推进位点"]
    M12 --> M13["创建 InvisibleEntry lease，累积消息"]
    M13 --> M14{"达到 batch 或 deadline?"}
    M14 -->|否| M15["短等 notify/超时后重试"] --> M11
    M14 -->|是| M16["返回消息流；空则返回空批次"]
```

**对齐/差异注记**
- 5.5.1 的 POP 在 broker 侧由 `PopMessageProcessor` 执行；mq-rs 在 broker 进程内直接维护内存 lease + group offset，实现同一业务语义；
- mq-rs `maxAttempts` 来自客户端 Settings，默认 17，可由 `MQ_GRPC_MAX_ATTEMPTS` 覆盖；达到上限复制到 `%DLQ%<group>` 并推进 offset；
- filter：TAG 按 `||` 分割、trim、去除空片段；SQL 空表达式报 `Expression can't be null! SQL92`。

---

## 3. gRPC ACK / ChangeInvisibleDuration

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["AckMessageRequest"] --> B["校验 topic/group"]
    B -->|失败| E1["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    B -->|通过| C["逐条解析 receipt handle"]
    C -->|非法| E2["INVALID_RECEIPT_HANDLE"]
    C -->|有效| D["移除对应 lease；确认/推进位点"]
    D --> F["返回 entries 状态；顶层 Status 汇总"]
    G["ChangeInvisibleDurationRequest"] --> H["校验 topic/group"]
    H --> I{"duration 在 0..12h?"}
    I -->|否| E3["ILLEGAL_INVISIBLE_TIME"]
    I -->|是| J["查找 active lease，更新 invisibleUntil"]
    J -->|无 active lease| E4["顶层失败，receipt 原样返回"]
    J -->|成功| K["返回 Status + receipt_handle"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::ack_message"] --> M2["ACL READ 鉴权（可选）"]
    M2 --> M3["校验 topic/group"]
    M3 -->|失败| M4["顶层 Status，entries 为空"]
    M3 -->|通过| M5["逐条 decode_receipt"]
    M5 -->|非法| M6["entry 状态错误"]
    M5 -->|有效| M7["清理 stale lease，mark_acked_and_advance 推进 commit"]
    M7 --> M8["移除 invisible lease；entries 返回"]
    M8 --> M9["顶层 Status 由 entries 汇总"]
    N1["grpc.rs::change_invisible_duration"] --> N2["校验 topic/group"]
    N2 --> N3["duration<0 或 >12h 分别报错"]
    N3 --> N4["查找 active lease"]
    N4 -->|无| N5["顶层 InternalServerError: changeInvisibleDuration failed: status is abnormal"]
    N4 -->|有| N6["更新 lease.visible_at，返回原 receipt_handle"]
```

**对齐/差异注记**
- mq-rs 的 receipt handle 为内部编码 `(group, topic, queue, offset)`；
- ACK 会额外清理重复投递产生的旧 lease，避免位点被永久阻塞；
- ChangeInvisibleDuration 必须命中 active lease，否则顶层失败，与 5.5.1 保持同一业务约束。

---

## 4. gRPC EndTransaction

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["EndTransactionRequest"] --> B["validateTopic"]
    B -->|失败| E1["ILLEGAL_TOPIC"]
    B -->|通过| C["transaction_id / message_id 提取"]
    C --> D{"resolution"}
    D -->|COMMIT| F["向 broker 提交 half message"]
    D -->|ROLLBACK| G["向 broker 回滚 half message"]
    D -->|UNKNOWN 或其他| H["按 broker 协议传递 UNKNOWN 处理"]
    F --> I["按 broker 结果设置 Status"]
    G --> I
    H --> I
    I --> J["END_TRANSACTION 响应"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::end_transaction"] --> M2["grpc_validate_topic"]
    M2 -->|失败| M3["ILLEGAL_TOPIC"]
    M2 -->|通过| M4["transaction_id 去空白后为空?"]
    M4 -->|是| M5["INVALID_TRANSACTION_ID"]
    M4 -->|否| M6{"resolution"}
    M6 -->|COMMIT| M7["store.commit_half；None→NOT_FOUND"]
    M6 -->|ROLLBACK| M8["store.rollback_half；false→NOT_FOUND"]
    M6 -->|其他| M9{"half 是否存在?"}
    M9 -->|是| M10["OK，half 保持 pending"]
    M9 -->|否| M11["NOT_FOUND"]
    M7 --> M12["设置 Status 返回"]
    M8 --> M12
```

**对齐说明**：5.5.1 对 UNKNOWN 发送 oneway `TRANSACTION_NOT_TYPE` 并返回 OK（half message 保持 pending）；mq-rs 2.19.72 起在 half 存在时返回 OK 且不改变状态，不存在时返回 NOT_FOUND。

---

## 5. gRPC QueryRoute / QueryAssignment

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["QueryRouteRequest"] --> B["validateTopic"]
    B -->|失败| E1["ILLEGAL_TOPIC"]
    B -->|通过| C["获取 TopicRouteData / TopicMessageType"]
    C --> D["按 queueData.perm 生成队列权限：READ/WRITE/READ_WRITE/NONE"]
    D --> E["accept_message_types：NORMAL/FIFO/DELAY/TRANSACTION/LITE/PRIORITY/MIXED 映射"]
    E --> F["QueueAssignment 查询"]
    F --> G["validateTopicAndConsumerGroup"]
    G -->|失败| E2["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    G -->|通过| H["按策略分配：AVG/AVG_BY_CIRCLE；BROADCASTING 全部队列；FIFO 全部队列"]
    H --> I["非 FIFO/Lite 返回 queueId=-1"]
    I --> J["QueryAssignmentResponse"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::query_route / query_assignment"] --> M2["grpc_validate_topic / grpc_validate_group"]
    M2 -->|失败| M3["ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP"]
    M2 -->|通过| M4["store.topic_message_type + topic_perm"]
    M4 --> M5["queues_of：permission 由 perm 位 4/2 映射；accept types 由消息类型映射"]
    M5 --> M6["QueryAssignment：读取 FIFO/group 属性与注册客户端"]
    M6 --> M7["AVG/AVG_BY_CIRCLE 负载均衡；广播/ FIFO 全员；未知策略空分配"]
    M7 --> M8["POP 使用 queueId=-1；普通队列返回具体 queue"]
    M8 --> M9["构造 QueryRouteResponse / QueryAssignmentResponse"]
```

**对齐/差异注记**
- 权限位映射与 5.5.1 `RouteActivity.convertToPermission` 一致（6→READ_WRITE、4→READ、2→WRITE、0→NONE）；
- MIXED 的 accept types 与 5.5.1 相同，仅包含 NORMAL/FIFO/DELAY/TRANSACTION；
- **对齐说明（2.19.79）**：per-topic `readQueueNums/writeQueueNums` 持久化到 `topic_queue_nums.json`；
  gRPC QueryRoute/QueryAssignment 与 Remoting QueryAssignment 按 5.5.1 权限顺序和 read/write 数量生成队列；
  admin topic 配置返回 per-topic 数量；当某个 topic 需要更多队列时物理队列池按需扩展。

---

## 6. Telemetry / Heartbeat / NotifyClientTermination

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["TelemetryCommand(Settings)"] --> B{"pub_sub 分支"}
    B -->|PUBLISHING| C["逐 topic validateTopic，registerProducer(topic)"]
    B -->|SUBSCRIPTION| D["validateConsumerGroup，registerConsumer(group, subscriptions, true)"]
    B -->|未设置| E["gRPC INVALID_ARGUMENT：没有 publishing/subscription data"]
    C --> F["保存 Settings；返回 server 覆盖后的 Settings"]
    D --> F
    F --> G["Heartbeat"]
    G --> H["按 clientType/group 注册 ClientChannel/Consumer；更新 lastSeen"]
    H --> I["NotifyClientTermination"]
    I --> J["removeAndGetClientSettings"]
    J --> K["按类型校验 group；unregisterConsumer/移除 client"]
    K --> L["Lite 客户端 offlineClientLiteSubscription COMPLETE_REMOVE"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::telemetry"] --> M2{"client_type 是否指定?"}
    M2 -->|否| M3["TelemetryCommand BadRequest"]
    M2 -->|是| M4{"pub_sub 是否存在?"}
    M4 -->|否| M5["流错误 INVALID_ARGUMENT: there is no publishing or subscription data in settings"]
    M4 -->|是| M6{"publishing 或 subscription"}
    M6 -->|publishing| M7["逐 topic grpc_validate_topic；register_producer"]
    M6 -->|subscription| M8["grpc_validate_group；set_client_subscriptions 写入 owner/subscription"]
    M7 --> M9["保存 client_settings / client_type / request_timeout；回显 server_settings"]
    M8 --> M9
    M9 --> M10["heartbeat：注册/更新 ClientEntry，group 校验，producer topic 注册"]
    M10 --> M11["notify_client_termination：移除 Settings"]
    M11 --> M12["consumer：校验 group；remove_client_subscriptions；lite COMPLETE_REMOVE"]
    M12 --> M13["移除 client_types/client entry；unregister_client；返回 OK"]
```

**对齐/差异注记**
- mq-rs 对 `client_type` 缺失返回 BadRequest 命令帧；5.5.1 客户端正常流程总会提供；
- mq-rs 把订阅写入 `client_subscriptions/client_subscription_owners`，支持按 `(clientId, group)` 精确清理；Remoting HEART_BEAT 复用同一所有权机制；
- 5.5.1 使用 ConsumerManager 管理生命周期；mq-rs 以 ClientEntry + store owner 近似，在线状态同时考虑 Remoting consumer ids；
- 2.19.74 起 Telemetry subscription 的 SQL 空过滤表达式会按 5.5.1 buildSubscriptionData 返回
  INVALID_ARGUMENT "expression format is not correct" 并结束流。

---

## 7. Lite 订阅 / LMQ / POP_LITE / ACK_LITE

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["SyncLiteSubscriptionRequest"] --> B["校验 group 生命周期与 consume.enable"]
    B --> C["校验 action 与 liteTopic 集合/配额"]
    C --> D["校验 bind topic 与 lite 模式、客户端配额"]
    D --> E["更新 client2Subscription 与 liteTopic2Group"]
    E --> F["COMPLETE_REMOVE：offlineClientLiteSubscription 清理客户端订阅"]
    G["消息发送 LiteTopic"] --> H["LMQ 名称 %LMQ%$bind$lite 写入多队列"]
    H --> I["POP_LITE：按 lite topic 的 LMQ 队列读取；组/lite 独立位点"]
    I --> J["ACK_LITE：按 receipt 确认，推进对应 LMQ 位点"]
```

### mq-rs

```mermaid
flowchart TD
    M1["grpc.rs::sync_lite_subscription"] --> M2["校验 group、action、lite topic 格式"]
    M2 -->|失败| M3["ILLEGAL_TOPIC / ILLEGAL_LITE_TOPIC / 配额错误"]
    M2 --> M4["校验 consume.enable、bind topic、客户端/全局配额"]
    M4 --> M5["store.sync_lite_subscription_for_client：client 所有权 + (group,bind) 并集"]
    M5 --> M6["消息发送：mq-lite encode_lite_lmq_topic 生成 %LMQ%$bind$lite"]
    M6 --> M7["receive_message：Lite client 读取目标为各 %LMQ% 队列"]
    M7 --> M8["独立组位点、lease、过滤；ACK 推进对应 LMQ 位点"]
    M8 --> M9["Notify termination：COMPLETE_REMOVE 清理 client 订阅"]
```

**对齐/差异注记**
- 配额：客户端默认 2000 + 300/组，broker 活跃配额 `MQ_LITE_MAX_SUBSCRIPTIONS` 默认 100000；
- LMQ 命名与 `%LMQ%$<bind>$<lite>` 隔离按 5.5.1；
- **对齐说明（2.19.73）**：client 以首次 group 为身份，lite topic 按请求 bind 分别保存；切换 bind 后新 lite 归入新 bind，组级并集重建；COMPLETE_REMOVE 清理该 client 所有 bind，COMPLETE_ADD 替换整个 client 集合，对应 5.5.1 `client2Subscription` / lmqName 语义。

---

## 8. Remoting SendMessage

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["SEND_MESSAGE / SEND_MESSAGE_V2"] --> B["Broker ACL/权限与 broker 只读检查"]
    B --> C["解析 header/body；topic 校验与自动创建"]
    C --> D["校验队列 id 范围、消息类型/属性"]
    D --> E["写入 CommitLog；reput 生成 CQ/IndexFile"]
    E --> F["返回 SEND_OK 或错误码"]
    G["BATCH 消息"] --> H["逐条校验/写入，返回 BATCH 结果"]
```

### mq-rs

```mermaid
flowchart TD
    M1["server.rs 匹配 SEND_MESSAGE / SEND_MESSAGE_V2 / BATCH"] --> M2["ACL 鉴权（可选）"]
    M2 --> M3["broker 只读/副本状态检查"]
    M3 --> M4["解析 ext/body；topic 写权限检查"]
    M4 --> M5["校验 topic、属性、queueId"]
    M5 --> M6["StoredMessage 构造；store.append / append_batch"]
    M6 --> M7["返回 SUCCESS/NO_PERMISSION/SYSTEM_ERROR 等响应码"]
```

**对齐/差异注记**
- mq-rs 的 `SEND_MESSAGE_V2` 同时支持 `b`（brokerName）与 topic 字段；topic 只读返回 `NO_PERMISSION`；
- 5.5.1 对普通发送的 topic perm 检查与 4.x 兼容行为存在实现细节差异，mq-rs 保留显式只读拒绝（R799）并已测试。

---

## 9. Remoting Pull/POP 与消息请求模式

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["QUERY_ASSIGNMENT"] --> B["校验 group；读取 SubscriptionGroup 的消息模式"]
    B --> C["messageRequestMode 默认 PULL；RETRY 强制 PULL"]
    C --> D["SET_MESSAGE_REQUEST_MODE"]
    D --> E["校验 group 存在；持久化模式"]
    F["PULL_MESSAGE"] --> G["校验 group/topic；读取 offset；长轮询"]
    H["POP_MESSAGE"] --> I["按 group 模式分配队列；POP 共享/租约过滤"]
    I --> J["返回消息/偏移/租约句柄"]
```

### mq-rs

```mermaid
flowchart TD
    M1["server.rs QUERY_ASSIGNMENT"] --> M2["校验 topic/group；读取 store 持久化 pattern"]
    M2 --> M3["默认 PULL；RETRY 强制 PULL；POP 返回 queueId=-1"]
    M3 --> M4["CLUSTERING：AVG/AVG_BY_CIRCLE 使用注册 consumerIds；BROADCASTING 全员"]
    M5["SET_MESSAGE_REQUEST_MODE"] --> M6["校验 group 存在；保存 group messageRequestMode"]
    M7["PULL_MESSAGE"] --> M8["校验 group/topic；offset 读取；长轮询与过滤"]
    M9["POP_MESSAGE"] --> M10["popShareQueueNum 共享；lease/attempt 过滤；返回 MessageExt"]
```

**对齐/差异注记**
- 5.5.1 默认 `defaultMessageRequestMode=PULL`；mq-rs 同样默认 PULL，`%RETRY%` 始终 PULL；
- 自定义策略名称在 5.5.1 内置仅 AVG/AVG_BY_CIRCLE，mq-rs 对未知策略返回空分配；
- `popShareQueueNum` 共享队列语义已实现。

---

## 10. Remoting Heartbeat / Unregister 与订阅所有权

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["HEART_BEAT"] --> B["解析 clientId、ConsumerData/ProducerData"]
    B --> C["注册 ConsumerGroup/ProducerGroup；记录通道与订阅表"]
    C --> D["创建 %RETRY%group；通知消费组变化"]
    E["UNREGISTER_CLIENT"] --> F["移除 producer/consumer channel；清理组信息"]
    F --> G["通知消费组 consumerIds 变化"]
```

### mq-rs

```mermaid
flowchart TD
    M1["server.rs HEART_BEAT"] --> M2["解析 body：clientID / consumerDataSet / producerDataSet"]
    M2 --> M3["consumer：register_consumer_addr + consumer_meta；创建 %RETRY%group"]
    M3 --> M4["set_client_subscriptions(clientId, group, subscriptionDataSet)"]
    M4 --> M5["config.consumers.register；通知 NOTIFY_CONSUMER_IDS_CHANGED"]
    M5 --> M6["producer：register producer + store.register_producer"]
    M7["UNREGISTER_CLIENT"] --> M8["unregister_client + remove_client_subscriptions + release locks"]
    M8 --> M9["通知相关消费组 consumerIds 变化"]
```

**对齐/差异注记**
- `client_subscriptions` 以 `(clientId, group)` 为键，支持同一 Remoting client 多消费组；
- 订阅清理仅在最后一个 owner 消失且 consumer_ids 为空时删除 store 订阅；
- 5.5.1 由 ConsumerManager 维护；mq-rs 用 store 所有权关系近似并通过测试验证主要路径。

---

## 11. 重试 / DLQ

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["POP 拉取消息"] --> B["attempt/retry 计数"]
    B --> C{"超过最大尝试次数?"}
    C -->|否| D["正常投递/重试"]
    C -->|是| E["PopMessageResultFilter：TO_DLQ"]
    E --> F["写入 %DLQ%group；原消息标记已处理"]
    D --> G["ACK/重新投递；重试 topic / 延迟重试"]
```

### mq-rs

```mermaid
flowchart TD
    M1["receive_message 读消息"] --> M2["delivery_attempts 计数"]
    M2 --> M3{"attempt >= maxAttempts?"}
    M3 -->|否| M4["创建 lease 交付；未 ACK 到期重投"]
    M3 -->|是| M5["write_dead_letter：写入 %DLQ%group"]
    M5 --> M6["成功：移除 attempt，advance_commit"]
    M6 --> M7{"写 DLQ 失败?"}
    M7 -->|是| M8["恢复 acked，等待下次重试"]
    M4 --> M9["Remoting 重试主题 %RETRY%group + sendMessageBack"]
```

**对齐/差异注记**
- gRPC maxAttempts 默认 17、来自 Settings；Remoting 重试主题与 `%RETRY%` 队列按 4.9.8/5.5.1 兼容；
- DLQ 写入失败时不会错误推进位点。

---

## 12. 消息落盘、CQ 与索引

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["appendMessage"] --> B["CommitLog 追加记录（单 CommitLog）"]
    B --> C["ReputMessageService 异步/顺序构建 CQ"]
    C --> D["写 ConsumeQueue 20B entry"]
    B --> E["IndexFile 写入 key/uniqKey/time 索引"]
    B --> F["flush 策略（同步/异步）"]
    C --> G["消息可被 Pull/POP 读取"]
    E --> H["按 key/time 查询"]
```

### mq-rs

```mermaid
flowchart TD
    M1["store.append / append_batch"] --> M2["分片 CommitLog（默认 8 shards）；线程本地 encode/frame 缓冲"]
    M2 --> M3["queue 锁内分配 queue_offset；写 CQ 20B entry"]
    M2 --> M4["IndexFile put_many/put_topic_key"]
    M2 --> M5["index_log append / append_buffered；dedup map"]
    M2 --> M6["分片 by_id 索引；单条发送跳过 by_physical"]
    M3 --> M7["消息内存队列可见；notify 唤醒长轮询"]
    M8["启动恢复/惰性模式"] --> M9["扫描 CommitLog/CQ 重建长度与索引；修复 CQ tail"]
```

**对齐/差异注记**
- commitlog/CQ/index 文件格式保持 RocketMQ 兼容（`--commitlog-format rocketmq` 支持 TOTALSIZE 格式）；
- 性能优化最近完成：frame 缓冲复用、单条发送跳过物理索引、index_file/index_log 分配优化、16 分片消息内存索引；
- 分片 commitlog 是 mq-rs 扩展；5.5.1 走单 CommitLog + reput。

---

## 13. Topic / Group 管理

### RocketMQ 5.5.1

```mermaid
flowchart TD
    A["UPDATE_AND_CREATE_TOPIC"] --> B["校验 topic 名称/权限/属性；默认 message.type=NORMAL"]
    B --> C["持久化 TopicConfig；注册路由"]
    D["UPDATE_AND_CREATE_SUBSCRIPTION_GROUP"] --> E["校验 group；attributes 如 consume.enable / orderly / lite.bind.topic"]
    E --> F["持久化 SubscriptionGroupConfig"]
    G["DELETE_TOPIC / DELETE_SUBSCRIPTION_GROUP"] --> H["清理路由、位点与订阅"]
    I["GET_ALL_TOPIC_CONFIG / LIST_SUBSCRIPTION"] --> J["输出配置/在线状态"]
```

### mq-rs

```mermaid
flowchart TD
    M1["server.rs admin 请求"] --> M2["ACL admin 权限检查"]
    M2 --> M3["UPDATE_AND_CREATE_TOPIC：解析 body/perm/attributes；默认 NORMAL；set_topic_perm/message_type"]
    M3 --> M4["持久化 topic_perms/topic_message_types/admin_meta；注册路由"]
    M5["GROUP 管理"] --> M6["解析 group attributes：consume.enable/orderly/lite.bind.topic；持久化 admin_meta"]
    M7["DELETE 请求"] --> M8["清理 topic/group 相关状态、位点、订阅、CQ"]
    M9["gRPC admin ListSubscription/ListConsumerConnection"] --> M10["合并 gRPC ClientEntry 与 Remoting consumer；输出 online/语言版本"]
```

**对齐/差异注记**
- Topic 权限、message.type、group 属性已持久化到 admin_meta；
- `ListSubscription` online 同时考虑 gRPC ClientEntry 与 Remoting consumer_ids；
- ListConsumerConnection 对 gRPC 使用 Settings.user_agent 的 language/version，Remoting 使用 HEART_BEAT 命令头记录。

---

## 14. 总结：已对齐与剩余差异

### 已对齐（主要证据）

- **协议层**：`messaging_min.proto` Code 枚举、请求/响应 data format、gRPC 校验文案、InvisibleTime、过滤表达式、事务枚举、ACK/offset 语义；
- **客户端**：官方 Java gRPC 矩阵、Go/Node/Python/C#/Rust 发送/接收/ACK、Java 5.2.2 Perf5；
- **官方 5.5.1 对比**：同机 Java Perf5（mq-rs send 4,679 / recv 1,914 TPS 对官方 send 2,312–2,345 / recv 657–690 TPS）；
- **性能**：标准套件 async 中位 25,694（三轮 25,694/26,567/25,523，单轮均 >25k）、sync 中位 11,541；单轮 async 55k 28,090 TPS。

### 剩余说明（已无阻断性业务差异）

1. 5.5.1 proxy gRPC 的 32 条 GrpcProxyException/writeAndComplete 文案已全部匹配；
   非该集合或其他路径的极少数措辞仍可能不同；
2. 物理偏移查询在单条 SEND 后可回退内存队列扫描；内存未命中时现在继续 CQ 扫描，
   避免 lazy/已卸载队列返回 None；
3. 官方 5.5.1 proxy 的 Java/Node/Go/C# 基线已完成；Python Receive 触发官方 proxy Settings NPE（mq-rs 30/30 正常），Rust 5.0.0 TLS 未实现。

> 文中的流程图为逻辑级说明；性能数值与对比条件见 `docs/115`、`docs/117`、`docs/184`、`docs/186`。
