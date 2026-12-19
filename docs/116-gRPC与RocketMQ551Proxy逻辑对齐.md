# gRPC 数据面与 RocketMQ 5.5.1 Proxy 逻辑对齐

> 日期：2026-12-16；对照 `rocketmq-all-5.5.1/proxy/.../grpc/v2` 与
> `rocketmq-proto-2.1.2.jar` 的 `apache.rocketmq.v2.Code`。

## 1. 源码对照点

阅读了 5.5.1 Proxy 的以下逻辑：
- `consumer/ReceiveMessageActivity`：pollingTime 公式、deadline 不足错误码、
  autoRenew、invisible time、filter 表达式、跨队列 POP；
- `producer/SendMessageActivity`：topic 校验、body 非空/≤4MB、user property
  数量/保留键/总大小、message_id、事务与延迟冲突、事务恢复时长、tag/key/group；
- `consumer/AckMessageActivity` / `ChangeInvisibleDurationActivity` / 生产者的
  `RecallMessageActivity`、`ForwardMessageToDLQActivity`；
- `common/GrpcValidator`、`config/ProxyConfig` 默认值（minInvisible 10s、
  maxInvisible 12h、maxMessageGroup 64B、maxDelay 1d、maxMessageSize 4MB、
  userPropertyMaxNum 128、maxUserPropertySize 16KiB、
  maxTransactionRecoverySecond 3600、enableMessageBodyEmptyCheck true）。

## 2. 已对齐实现（2.19.1 更新）

1. `messaging_min.proto` 的 `Code` 枚举覆盖 rocketmq-proto 2.1.2 的取值，包括
   `ILLEGAL_POLLING_TIME=40018`、`ILLEGAL_OFFSET=40019`、`ILLEGAL_LITE_TOPIC=40020`、
   `OFFSET_NOT_FOUND=40404`、`MESSAGE_BODY_EMPTY=41302` 与 lite topic 配额码。
2. **发送路径**：
   - 空请求/混合 topic → `MESSAGE_CORRUPTED`；
   - topic：非空、长度 ≤127、仅 `%|a-zA-Z0-9_-`、禁止系统 topic → `ILLEGAL_TOPIC`；
   - body 为空 → `MESSAGE_BODY_EMPTY`；>4MB → `MESSAGE_BODY_TOO_LARGE`；
   - user properties：数量 >128 或 key/value/tag/keys 累计 >16KiB →
     `MESSAGE_PROPERTIES_TOO_LARGE`；系统保留键或控制字符 →
     `ILLEGAL_MESSAGE_PROPERTY_KEY`；
   - message_id 为空 → `ILLEGAL_MESSAGE_ID`；
   - 事务消息带 delivery timestamp → `BAD_REQUEST`；事务恢复时长 >1h →
     `BAD_REQUEST`；
   - tag/key/message group/delay 校验保持对齐；
   - `body_encoding=GZIP` 写入 MessageSysFlag(0x1) 并在消费端回传。
3. **接收路径**：
   - pollingTime 按 5.5.1：优先 `long_polling_timeout`，否则
     `timeRemaining - requestTimeout/2`（requestTimeout 来自 Telemetry Settings），
     夹在 [5s, 20s]；不足最小轮询时间时按客户端版本返回
     `ILLEGAL_POLLING_TIME`（>=5.0.3）或 `BAD_REQUEST`；
   - `auto_renew=true` 使用 60s 默认不可见时间并跳过最小不可见时间校验；
   - 跨 topic 全队列 POP；filter 表达式、topic/group 校验；
   - `invisible_duration` [10s, 12h] → `ILLEGAL_INVISIBLE_TIME`；
   - **maxAttempts 自动 DLQ（2.19.3）**：消费端 Settings 的 maxAttempts
     （默认 17，`MQ_GRPC_MAX_ATTEMPTS` 可覆盖）生效；重投达到上限的消息复制到
     `%DLQ%<group>`，原 offset 标记为已处理并推进位点（对齐
     `PopMessageResultFilterImpl` 的 TO_DLQ）。
4. **ACK / 修改不可见时间 / Recall / DLQ**：
   - topic/group 校验；无效 receipt handle → `INVALID_RECEIPT_HANDLE`；
   - ChangeInvisibleDuration 上限 12h；Recall/DLQ 校验 topic/group。
5. **QueryRoute / QueryAssignment / QueryOffset / UpdateOffset**：
   topic/group 格式与系统资源校验；负 offset 拒绝。
6. **消息属性与类型（2.19.4）**：gRPC 发送写入 5.5.1 官方属性键
   `__SHARDINGKEY`、`TRAN_MSG=true`、`TIMER_DELIVER_MS`、`TRACE_CONTEXT`；
   消费转换按 `TopicMessageType.parseFromMessageProperty` 推断并回传
   `message_type` 与 `trace_context`，同时不把保留键混入 user_properties；
   - **digest 与时间（2.19.5）**：`body_digest` 改为 5.5.1 的 MD5（大写 32 hex，
     对齐 `BinaryUtil.generateMd5`）；`delivery_timestamp` 仅在存在 TIMER_* 属性
     时回传，并按 `TIMER_DELIVER_MS` / `TIMER_DELAY_SEC` 计算延迟到期时间。
7. **Telemetry Settings（2.19.2）**：协议与 5.5.1 `GrpcClientSettingsManager` 对齐，
   克隆客户端 Settings 后覆盖：
   - Producer：`publishing.max_body_size=4MB`、`validate_message_type=true`；
     backoff maxAttempts=3、exponential 10ms–1000ms×2；
   - Consumer：保留客户端订阅列表；fifo 由 group 配置决定；
     `receive_batch_size=32`（FIFO 同样 32）、`long_polling_timeout=20s`；
     backoff maxAttempts=17、exponential 5s–2h×2；
   - QueryRoute/QueryAssignment 的 `accept_message_types` 按主题消息类型生成
     （默认 MIXED 时包含 NORMAL/FIFO/DELAY/TRANSACTION）。
8. **TopicMessageType（2.19.6）**：BrokerStore 按主题保存消息类型（默认 MIXED），
   通过 UPDATE_AND_CREATE_TOPIC 的 attributes
   `+message.type=NORMAL|FIFO|DELAY|TRANSACTION|LITE|PRIORITY|MIXED`
   设置、`-message.type` 清除，并持久化到 admin_meta；GET_ALL_TOPIC_CONFIG 输出
   attributes；gRPC/Remoting 发送按 `TopicMessageType.parseFromMessageProperty`
   校验，冲突分别返回 `MESSAGE_PROPERTY_CONFLICT_WITH_TYPE` / `MESSAGE_ILLEGAL`。
   **2.19.17**：UPDATE_AND_CREATE_TOPIC 新建且未给 attributes 时默认 NORMAL
   （对齐 5.5.1 TopicConfig 默认 message.type）。
   **2.19.18**：自动创建主题（发送/路由首次触达）默认也改为 NORMAL（5.5.1 对齐）；
   可通过 `MQ_DEFAULT_TOPIC_MESSAGE_TYPE=MIXED` 显式回退旧的混合类型行为。
9. **PRIORITY / LITE（2.19.7）**：MessageType 增加 LITE/PRIORITY，SystemProperties
   增加 `lite_topic=21`、`priority=22`；写入官方属性 `_SYS_MSG_PRIORITY_`、
   `__LITE_TOPIC`；消费端按 TRANSACTION→DELAY→FIFO→PRIORITY→LITE 推断消息类型并回传；
   gRPC/Remoting 校验 `ILLEGAL_LITE_TOPIC`；PRIORITY 主题按
   `queueId=min(priority, queues-1)` 映射。
10. **gRPC LITE 消费者（2.19.9）**：ClientType 补齐 PULL_CONSUMER=4、
    LITE_PUSH_CONSUMER=5、LITE_SIMPLE_CONSUMER=6；Telemetry 按 5.5.1 返回
    `lite_subscription_quota=2000` 与 `max_lite_topic_size=64`；SyncLiteSubscription
    写入组订阅；Lite 消费者 ReceiveMessage 仅投递已订阅 lite topic（支持 `*`），
    未订阅 lite 消息跳过并推进组位点。
    **2.19.11 增强**：gRPC SendMessage 将 LITE 消息多分发到 LMQ（保留
    bind topic 副本，LMQ 副本带 `__LMQ_BIND_TOPIC` 用于回显）；Lite 消费者从各自的
    LMQ 队列读取，receipt handle 指向 LMQ topic，从而拥有每个 lite topic
    独立的组偏移；普通消费者仍从 bind topic 读取。
    **2.19.12 增强**：LMQ 名改为 5.5.1 `LiteUtil.toLmqName` 的
    `%LMQ%$<bindTopic>$<liteTopic>`，不同 bind topic 的同名 lite topic 相互隔离；
    `*` 通配符只枚举当前 bind topic 的 LiteTopic LMQ 队列。
    **2.19.13 增强**：SyncLiteSubscription 的 PARTIAL_ADD 应用 `offset_option`，
    支持 OFFSET、Policy MIN/MAX、TAIL_N（TIMESTAMP 忽略、Policy LAST 不变），
    重置时会清理该组在该 LMQ 队列的 invisible/acked/attempt 状态。
    **2.19.14 增强**：Remoting SEND 同样将带 `__LITE_TOPIC` 的消息多分发到
    `%LMQ%$<bindTopic>$<liteTopic>`；POP_LITE_MESSAGE/ACK_LITE_MESSAGE 按 ext 的
    bind topic 计算 LiteTopic LMQ 名（无 bind topic 时兼容旧 `%LMQ%<lite>` 命名）。
    **2.19.15 增强**：Remoting LITE_SUBSCRIPTION_CTL 同步写入 store 的
    `(group, bindTopic)` 订阅并在 PARTIAL_ADD 应用 `offsetOption`
    （POLICY MIN/MAX、OFFSET、TAIL_N；TIMESTAMP 忽略），重置时清理 POP 租约；
    POP_LITE 优先按 store 的 `(group, bindTopic)` 订阅选择 LMQ 队列。
    **2.19.25 增强**：gRPC SyncLiteSubscription 按 5.5.1 ClientActivity 校验
    topic/group（ILLEGAL_TOPIC / ILLEGAL_CONSUMER_GROUP）；PARTIAL_ADD 的每个
    lite topic 校验空白、>64 字节与字符集（ILLEGAL_LITE_TOPIC，与 SendMessage 共用
    校验函数）。
    **2.19.26 增强**：SyncLiteSubscription 对齐 5.5.1 ClientProcessor 的配额校验：
    liteTopicSet 大小超过 group quota + 300 时返回 LITE_SUBSCRIPTION_QUOTA_EXCEEDED；
    group quota 默认 2000（MQ_LITE_CLIENT_QUOTA 可覆盖）。
    **2.19.27 增强**：订阅组属性持久化到 admin_meta（GET_ALL_SUBSCRIPTION_GROUP_CONFIG
    透出 attributes 与 consumeEnable）；SyncLiteSubscription 校验组配置的
    `lite.bind.topic`，不匹配返回 ILLEGAL_TOPIC（未配置时保留多 bind topic 兼容）；
    测试通过 admin 225 配置该属性并验证错误绑定被拒绝。
    **2.19.28 增强**：订阅组 `consume.enable=false` 时，gRPC ReceiveMessage 返回
    INTERNAL_SERVER_ERROR（5.5.1 proxy 对 broker NO_PERMISSION 的默认映射），
    gRPC SyncLiteSubscription 拒绝（Consumer group is not allowed to consume），
    Remoting PULL_MESSAGE/POP_MESSAGE 返回 NO_PERMISSION；测试通过 admin 225
    设置 consume.enable=false 并断言 gRPC 接收被拒绝。
    **2.19.29 增强**：Remoting LITE_SUBSCRIPTION_CTL 对齐 5.5.1
    LiteSubscriptionCtlProcessor：PARTIAL_ADD/COMPLETE_ADD 遇 consume.enable=false
    返回 ILLEGAL_OPERATION(604) 与提示；配额超限返回
    LITE_SUBSCRIPTION_QUOTA_EXCEEDED(2018)（协议新增 604/2018 响应码常量）。
    **2.19.30 增强**：新增 store 级 `lite_subscription_count()`；gRPC 与 Remoting
    LITE_SUBSCRIPTION_CTL 的 PARTIAL_ADD 在 active 引用数达到
    `MQ_LITE_MAX_SUBSCRIPTIONS`（默认 100000）时返回
    LITE_SUBSCRIPTION_QUOTA_EXCEEDED。计数维度为 (group, bindTopic, liteTopic)，
    与 5.5.1 的 (client, liteTopic) 近似但非完全相同。
    **2.19.31 增强**：移除进程级 group-only LiteSubscriptionRegistry；Remoting
    LITE_SUBSCRIPTION_CTL 的 action 应用全部由 store 的 (group, bindTopic) 订阅完成，
    配额统一使用 store 的 active 计数 + consume.enable 检查。
    **2.19.32 增强**：gRPC AckMessage 顶层 status 对齐 5.5.1
    AckMessageActivity.setAckResponseStatus：entries 为空返回
    INTERNAL_SERVER_ERROR；所有 entry code 相同则顶层为该 code；不同则返回
    MULTIPLE_RESULTS。测试断言无效 receipt handle 同时反映在 entry 与顶层。
    **2.19.33 增强**：ChangeInvisibleDuration 对已确认/不存在 POP 租约的 receipt
    handle 不再复活 invisible 状态，返回 INTERNAL_SERVER_ERROR
    "changeInvisibleDuration failed: status is abnormal"（5.5.1 行为）。
    **2.19.34 增强**：ForwardMessageToDeadLetterQueue 对齐 5.5.1
    validateTopicAndConsumerGroup 顺序（先 topic 后 group）；store read/append
    失败改为响应顶层 INTERNAL_SERVER_ERROR，不再返回传输层 gRPC Status。
    **2.19.35 增强**：NotifyClientTermination 对齐 5.5.1 ClientActivity：先移除并
    查找 client Settings（缺失返回 UNRECOGNIZED_CLIENT_TYPE）；按 Settings.client_type
    区分消费/生产/未知类型；消费类型校验 group（ILLEGAL_CONSUMER_GROUP）；成功后
    清理 client_types 与 clients 记录。测试的 Telemetry/终止请求显式携带
    x-mq-client-id。
    **2.19.36 增强**：admin 225 解析 consumeMessageOrderly 并写入组属性
    consume.message.orderly；GET_ALL_SUBSCRIPTION_GROUP_CONFIG 透出
    consumeMessageOrderly；gRPC Telemetry Settings、QueryAssignment、ReceiveMessage
    统一通过 store 判断 FIFO 组（env/CLI 配置仍保留）。
    **2.19.37 增强**：gRPC Heartbeat(PRODUCER) 将 Settings.publishing.topics 按
    topic 名注册为 producer group（5.5.1 registerProducer），NotifyClientTermination
    调用 store.unregister_client 注销 producer/consumer 记录。
    **2.19.38 增强**：EndTransaction 对齐 5.5.1：先校验 topic
    （ILLEGAL_TOPIC），再要求 transaction_id 非空
    （INVALID_TRANSACTION_ID "transaction id cannot be empty"）；message_id 可为空。
    **2.19.39 增强**：新增 clientId 维度 lite 订阅（5.5.1 client2Subscription）：
    `sync_lite_subscription_for_client` 维护 client -> (group, bind, lite set)，组级订阅
    仅保留仍被其他 client 引用的 lite；gRPC SyncLiteSubscription 从
    x-mq-client-id 取 clientId，Remoting LITE_SUBSCRIPTION_CTL 取 item.clientId；
    active 计数改为 (clientId, liteTopic)；LITE_* 客户端终止时执行
    offlineClientLiteSubscription 等价的 COMPLETE_REMOVE。
    **2.19.41 增强**：Remoting QUERY_ASSIGNMENT(400) 对齐 5.5.1
    QueryAssignmentProcessor：按持久化的 SET_MESSAGE_REQUEST_MODE(topic, group) 返回模式；
    未配置时默认 PULL（5.5.1 BrokerConfig.defaultMessageRequestMode）；%RETRY% 始终
    PULL；POP 模式返回单个 queueId=-1 assignment（allocate4Pop 的集合折叠）。
    **2.19.42 增强**：Remoting QUERY_ASSIGNMENT CLUSTERING 负载均衡对齐 5.5.1
    QueryAssignmentProcessor：按 store 中该 group 的 consumerIds 排序，AVG /
    AVG_BY_CIRCLE 分配队列；BROADCASTING 返回全部队列；未知/空 strategy 空分配。
    测试用 2 个 heartbeat 注册的 consumer 验证 AVG 将 4 队列均分为 0/1 与 2/3。
    **2.19.43 增强**：Remoting SET_MESSAGE_REQUEST_MODE 校验订阅组存在
    （SUBSCRIPTION_GROUP_NOT_EXIST）；QUERY_ASSIGNMENT POP 模式实现
    popShareQueueNum 共享（0<share<cidCount-1 时按 AVG/AVG_BY_CIRCLE 分配自身及后续
    N 个 client 的队列；cidCount>queueCount 时每 client 取 queue[index%len]）；
    抽取 allocate_queue_share 供 PULL/POP 复用。
    **2.19.44 增强**：commit writer 单消息写入路径复用 encode/scratch 缓冲：
    StoredMessage::encode_at_into + CommitLog::append_buffered，避免每条记录新建
    payload/frame Vec；RocketMQ 格式直接写 payload。2.19.44 压测 async 中位
    23,041 / sync 9,528（前一轮 22,193 / 9,170，宿主存在波动）。
    **2.19.45 增强**：SendMessage/SyncLiteSubscription 校验错误文案对齐 5.5.1：
    property key/value 控制字符分开提示；tag（空 tag 忽略、空白/|/控制字符分开）、
    keys（空白/控制字符分开）、message group（空白/超 64/控制字符分开）；
    lite topic 拆分空白/超 64/字符集三条提示（空白、>64、非法字符）；
    message_group 空字符串不再报错。
    **2.19.46 增强**：topic/group 名称校验文案对齐 5.5.1 Validators.checkTopic/checkGroup：
    超长使用 "The specified topic is longer than topic max length 127." /
    "the specified group[..] is longer than group max length: 120."；非法字符使用
    "contains illegal characters, allowing only ^[%|a-zA-Z0-9_-]+$"；长度按字符数。
    **2.19.47 增强**：Telemetry Settings 对齐 5.5.1 processAndWriteClientSettings：
    pub_sub 缺失返回 gRPC INVALID_ARGUMENT（"there is no publishing or subscription
    data in settings"）；publishing 逐 topic 校验并注册 producer；subscription 校验
    group 并把 subscriptions 写入 store（供 admin ListSubscription）；校验失败的
    Settings 以 INVALID_ARGUMENT "process client telemetryCommand failed. ..." 结束流。
    **2.19.48 增强**：gRPC 消费者终止时，若同组无其他 gRPC 消费者且 Remoting
    consumers 为空，则清理 store 中该组订阅（store.clear_group_subscriptions），
    避免 ListSubscription 残留离线订阅。
    **2.19.49 增强**：gRPC 订阅按 client 所有权清理（对齐 5.5.1 ConsumerManager
    客户端生命周期）：Telemetry Settings 通过 set_client_subscriptions 为每个
    (group, topic) 记录 client 所有者；Set 更新或终止时仅当最后一个 gRPC 所有者
    消失且 Remoting consumer 为空才删除 store 订阅；不再在终止时整组清空。
    **2.19.50 增强**：Remoting HEART_BEAT 的 subscriptionDataSet 改走
    set_client_subscriptions(clientId, group, entries)，UNREGISTER_CLIENT 调用
    remove_client_subscriptions；client_subscriptions 键改为 (clientId, group)，
    支持同一 client 多组并精确按 owner 清理，不再用 consumer_ids 近似。
    **2.19.52 增强**：gRPC QueryRoute/QueryAssignment 的 MessageQueue.permission
    由 topic perm 位推导（4=read、2=write；6→READ_WRITE、4→READ、2→WRITE、0→NONE），
    对应 5.5.1 convertToPermission/queueData.getPerm；默认 perm=6 时仍为 READ_WRITE。
    **2.19.53 增强**：admin ListSubscription 的 online 标志同时考虑 Remoting
    consumer_ids（store.consumer_ids），Remoting 消费者在线时订阅信息不再显示离线。
    **2.19.54 增强**：admin ListConsumerConnection 合并 Remoting consumer：按
    store.consumer_ids(group) 追加 Remoting 客户端连接，egress_ip 取 consumer_addr
    的 host 部分，message_model 取广播/集群配置，按 clientId 去重；
    **2.19.56 起** language/version 取 Remoting HEART_BEAT 命令头
    (cmd.language/cmd.version)，并随 client 注销清理，缺失时回退 UNKNOWN/空。
    **2.19.56 增强**：Remoting HEART_BEAT 记录每个 clientId 的 language/version，
    admin ListConsumerConnection 使用该元数据（不再固定 UNKNOWN/空），UNREGISTER_CLIENT
    清理；
    **2.19.57 起** gRPC 客户端使用 Telemetry Settings.user_agent 的 language/version
    （proto Language 枚举映射为 JAVA/CPP/DOT_NET/GOLANG/RUST/PYTHON/PHP/NODE_JS/
    RUBY/OBJECTIVE_C/DART/KOTLIN），缺失时回退 RUST/broker 版本。
    **2.19.57 增强**：MessagingAdminSvc 与 MessagingSvc 共享 client_settings；
    admin ListConsumerConnection 的 gRPC 客户端 language/version 取 user_agent，
    client_tracked 测试改为验证 RUST/5.0.0。
    **2.19.58 增强**：InvisibleTime 校验文案对齐 5.5.1 GrpcValidator：
    receive 小于 10s → "the invisibleTime is too small. min is 10000"，大于 12h →
    "the invisibleTime is too large. max is 43200000"；ChangeInvisibleDuration 允许
    最小值 0（负值 → "too small. min is 0"），最大值文案相同。
    **2.19.59 增强**：Receive 过滤表达式对齐 5.5.1 FilterAPI.build：
    TAG 不再拒绝单竖线/空片段/控制字符（按 `||` 分割、trim、丢弃空片段后匹配）；
    仅 SQL 空表达式返回 ILLEGAL_FILTER_EXPRESSION "Expression can't be null! SQL92"；
    空串与精确 "*" 视为 SUB_ALL，匹配时不再 trim 整个表达式（保留 5.5.1 空格语义）。
    **2.19.63 增强**：grpc_messaging 增加精确断言：非法 tag 的
    "tag cannot contain '|'"；InvisibleTime 过小/过大分别匹配 5.5.1 文案；
    SQL 空过滤表达式返回 "Expression can't be null! SQL92"。
    **2.19.72 增强**：EndTransaction UNKNOWN resolution 对齐 5.5.1：half 存在时
    按 one-way NOT_TYPE 语义返回 OK 且保持 pending，不存在时返回 NOT_FOUND；
    不再直接返回 BAD_REQUEST。
    **2.19.73 增强**：Lite client 订阅按 bind topic 分别保存 lite 集合并保持
    首次 group 身份；切换 bind 时新 lite 归入请求 bind，组级并集重建；
    COMPLETE_REMOVE 清理该 client 所有 bind，COMPLETE_ADD 替换整个 client 集合，
    对齐 5.5.1 client2Subscription / lmqName 语义。
    **2.19.74 增强**：Telemetry subscription 过滤表达式校验对齐 5.5.1
    ClientActivity.buildSubscriptionData：SQL 空表达式触发
    ILLEGAL_FILTER_EXPRESSION，并以 INVALID_ARGUMENT
    "process client telemetryCommand failed. expression format is not correct"
    结束流；TAG 空/普通表达式照常接受。
    **2.19.79 增强**：per-topic `readQueueNums/writeQueueNums` 持久化并用于
    gRPC QueryRoute/QueryAssignment（5.5.1 权限分组顺序与 read/write 数量）；
    物理队列池按需扩展，admin topic 配置读取真实数量。
    **2.19.80 增强**：gRPC/Remoting 其余按队列统计的管理路径改用 per-topic
    readQueueNums（DescribeGroupAccumulation、ResetGroupOffset、list queues、
    notification、query by timestamp、TopicStatsTable、broker runtime info 等）。
    **2.19.81 优化**：Remoting SEND queue 范围校验恢复为无锁物理队列池上限
    （per-topic read/write 限制由 route/admin 生效），恢复 async 中位 >25k。
    **2.19.83 增强**：gRPC SendMessage 对齐 GrpcMessagingApplication.validateContext：
    x-mq-client-id 缺失/空白时返回 CLIENT_ID_REQUIRED (40017) 与
    "client id cannot be empty"，entries 为空；测试夹具可通过
    MQ_GRPC_LEGACY_ALLOW_MISSING_CLIENT_ID=1 保留旧行为，默认严格。
    **2.19.84 增强**：QueryRoute 与 QueryAssignment 也校验 x-mq-client-id；
    缺失/空白返回 CLIENT_ID_REQUIRED (40017) "client id cannot be empty"，
    空 queues/assignments；mq-proxy query_assignment 转发自动补默认 client id。
    **2.19.85 增强**：AckMessage、ForwardMessageToDLQ、GetOffset、UpdateOffset、
    QueryOffset、RecallMessage、SyncLiteSubscription、Heartbeat、
    ChangeInvisibleDuration、NotifyClientTermination、EndTransaction 统一校验
    x-mq-client-id（CLIENT_ID_REQUIRED 40017）；mq-proxy 对 11 个转发方法补默认 id。
    **2.19.86 增强**：ReceiveMessage 与 PullMessage 流式 RPC 增加 x-mq-client-id
    校验：缺失/空白时首帧返回 Status(CLIENT_ID_REQUIRED=40017,
    "client id cannot be empty")；mq-proxy receive/pull 转发补默认 id。
    **2.19.87 增强**：Telemetry 流建立时校验 x-mq-client-id；缺失时对每个入站
    TelemetryCommand 返回 Status-only（40017 CLIENT_ID_REQUIRED）并保持流打开；
    mq-proxy telemetry 转发保留或补默认 client id。至此 5.5.1 proxy gRPC 的
    32 条 GrpcProxyException/writeAndComplete 文案扫描全部匹配。
    **2.19.88 整理**：mq-proxy send_message 复用 with_default_client_id；
    message_by_physical 内存扫描未命中时继续 CQ 扫描（lazy/卸载边界）。
    **2.19.19 增强**：GET_LITE_GROUP_INFO / GET_BROKER_LITE_INFO /
    GET_LITE_TOPIC_INFO / GET_LITE_CLIENT_INFO 均改为读取 store 的
    `(group, bindTopic)` 订阅聚合结果，不再读取 group-only 旧注册表。
    **2.19.16 增强**：Remoting SEND_BATCH_MESSAGE 对批次内每条带
    `__LITE_TOPIC` 的消息同样多分发到 `%LMQ%$<bindTopic>$<liteTopic>`；
    pop_e2e 增加批量 LITE 多分发断言。
11. **Heartbeat / Settings 严格化（2.19.10）**：Telemetry 按 client_id 保存 Settings；
    Heartbeat 必须已收到 Settings，否则返回 `UNRECOGNIZED_CLIENT_TYPE`；类型以
    Settings.client_type 为准（不再使用 Heartbeat 请求字段）；消费者类型校验 group
    （`ILLEGAL_CONSUMER_GROUP`）；PULL_CONSUMER 与未知类型返回
    `UNRECOGNIZED_CLIENT_TYPE`。
12. **SendMessage 错误顶层 Status（2.19.20/2.19.22）**：gRPC SendMessage 先对整批
    消息做校验（topic、body、message_id、属性、类型冲突等），任一失败立即返回顶层
    Status 且 entries 为空（对齐 5.5.1 `SendMessageActivity`）；空请求与混合 topic
    仍返回顶层 `MESSAGE_CORRUPTED`；broker 写入阶段错误也返回顶层 Status 且 entries
    为空（2.19.23），成功发送才返回 entries。
13. **QueryAssignment 模式（2.19.24）**：对齐 5.5.1 `RouteActivity.queryAssignment`；
    非 FIFO（以及 Lite group）每个 broker 返回 1 个 queueId=-1 的 POP 模式 assignment；
    FIFO 非 Lite 组返回全部队列（0..queues-1）。Lite 判断来自客户端类型或该组在
    store 的 Lite 订阅。

## 3. 测试

- `grpc_messaging` 共 39 tests：新增
  `grpc_validation_codes_match_rocketmq_5_5_1`、
  `grpc_send_validation_codes_match_5_5_1`、`grpc_receive_polling_errors_and_auto_renew_match_5_5_1`、
  `grpc_max_attempts_moves_message_to_dlq`、`grpc_delay_message_reports_type_and_due_time`、
  `grpc_topic_message_type_limits_accepted_types`、
  `grpc_lite_consumer_filters_subscribed_lite_topics`、
  `grpc_lite_lmq_isolated_by_bind_topic`、`grpc_lite_offset_option_resets_lite_offset`
  与 GZIP body_encoding 断言；
- `java-matrix5` 5.2.2 **8/8**（含官方 LiteSimpleConsumer 场景）、5.0.5 **8/8**
  （5.0.5 无 lite API，该场景 skipped）；
- `run-clients.sh go node python csharp` 各 30 条全部通过（2.19.51 复测，基于
  2.19.50 代码：Go 5.1.4 / Node 1.1.0 / Python / C# 均为 send+recv 30/30
  unique=expected）；Rust 5.0.0 10/10；
- Remoting 标准套件（2.19.21 复测，release，8 线程，1024B）：
  - Run A：async 24,213/23,697/21,580（中位 **23,697**）；sync
    10,455/10,644/10,947（中位 **10,644**）；failed=0；
  - Run B：async 24,295/24,378/25,100（中位 **24,378**，单次 25,100）；sync
    10,953/10,947/10,823（中位 **10,947**）；failed=0；
  - sync 门槛 10k 已稳定超过；async 单次达到 25k、中位距 25k 约 2.5%
    （宿主 i7-1165G7 / 8 逻辑核 / WSL2；官方 5.5.1 同机 sync 9,289 且 async 大量失败，见 docs/115）；
- Perf5（Java 5.2.2，TLS，1KB）：3000 条 `send` 1973 / `recv` 1510 TPS；
  10000 条 `send` 4636 / `recv` 1861 TPS，全部 `unique=expected`、
  `empty_rounds=0`；
- workspace tests **471 passed**（2.19.83 新增 client id 测试）。

## 4. 边界与说明（已对齐项与剩余说明）

- TopicMessageType 支持主题级配置与校验；显式创建与自动创建主题均默认 NORMAL
  （5.5.1 一致）；`MQ_DEFAULT_TOPIC_MESSAGE_TYPE` 可回退 MIXED；
- PRIORITY/LITE 类型与字段已支持；PRIORITY 按 5.5.1 broker queueId 映射；gRPC
  lite 消费者已使用 `%LMQ%$<bindTopic>$<liteTopic>` 多分发与每 lite topic 独立组偏移；
- Remoting lite ctl 与 gRPC 均使用 store 的 (group, bindTopic) 订阅，已无 group-only
  注册表；POP_LITE/ACK_LITE 必须提供 bind topic（缺失返回 SYSTEM_ERROR）；
- SendMessage 校验失败与写入失败均返回顶层 Status、entries 为空（5.5.1 一致）；
- broker 仅记录/回传 GZIP 标记，不做解压/重压缩（与 5.5.1 proxy 一致）；
- Heartbeat 已要求 Telemetry Settings；producer 的 topic 注册仅用于连接列表展示，
  mq-rs 未持久化 producer topic 集合。
