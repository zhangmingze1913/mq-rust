# 5.x gRPC RPC 覆盖矩阵与对标收官状态（R647）

> 日期：2026-12-06（R778 复核）
> R778 复核：17+16 个 RPC 处理函数均在 `grpc.rs` 中存在（以函数名为准；表内行号仅作参考，可能随重构漂移）。
> 范围：`apache.rocketmq.v2` MessagingService **17/17** RPC + Admin **16/16** RPC
> 用途：逐 RPC 给出实现位置、语义完整度、Rust 测试与官方 SDK 冒烟覆盖，供发布评审与后续补齐使用。

图例：✅ 完整 / 🟡 部分（有限制，见备注） / ⚪ 仅占位或降级实现

---

## 1. MessagingService（17 RPC）

| # | RPC | 实现（`mq-broker/src/grpc.rs`） | 语义 | Rust 测试 | 官方 SDK |
|---|---|---|---|---|---|
| 1 | SendMessage | `send_message` L503 | ✅ 普通/批量条目、延时（`delivery_timestamp`）、事务半消息、`recall_handle`、CRC32 | `grpc_send_message_stores_the_message` 等 20+ 处 | Simple/Push/PushRetry/PushDlq 生产者 |
| 2 | ReceiveMessage | `receive_message` L614 | ✅ 长轮询、invisible、`delivery_attempt` 递增、FIFO 不跳过队头、消息组透传 | 8 个用例（含长轮询/FIFO/attempt） | Simple/Push/PushRetry/PushDlq |
| 3 | AckMessage | `ack_message` L744 | ✅ 位点推进、清理 invisible/attempt；批量逐条状态 | `grpc_receive_and_ack_advance_the_consumer_offset` 等 | Simple/Push |
| 4 | QueryRoute | `query_route` L1141 | ✅ 每队列 + broker endpoints（IPv4，`--grpc-advertise`） | `grpc_route_assignment_and_heartbeat` | 全部客户端 |
| 5 | QueryAssignment | `query_assignment` L1183 | 🟡 返回队列 assignment；未做多消费者均衡/独占分配 | `grpc_route_assignment_and_heartbeat` | Simple/Push |
| 6 | Heartbeat | `heartbeat` L1213 | ✅ 客户端登记、TTL、`client_type` 校验 | `grpc_route_assignment_and_heartbeat` | 全部客户端 |
| 7 | ChangeInvisibleDuration | `change_invisible_duration` L1276 | ✅ 更新可见时间并按到期唤醒长轮询 | `grpc_delivery_attempt_grows_after_invisible_duration_change` | PushRetry |
| 8 | Telemetry | `telemetry` L1330 | 🟡 双向流保持、Settings 回包（Publishing/Subscription/退避）；未回传 `metric`/`client_properties` | telemetry 用例（经 `TelemetryCommand`） | 全部客户端 |
| 9 | NotifyClientTermination | `notify_client_termination` L1387 | ✅ 移除客户端登记 | `grpc_telemetry_and_client_termination` | 全部客户端 |
| 10 | EndTransaction | `end_transaction` L1398 | ✅ commit/rollback（含 Raft 路径） | `grpc_end_transaction_commits_and_rolls_back` | — |
| 11 | ForwardMessageToDeadLetterQueue | `forward_message_to_dead_letter_queue` L813 | ✅ `%DLQ%group` + `REAL_*` 属性 | `grpc_forward_to_dead_letter_queue`、`grpc_forward_message_to_dlq_stores_it_in_dlq_topic` | PushDlq（FIFO） |
| 12 | GetOffset | `get_offset` L893 | ✅ 组/队列位点 | `grpc_offsets_query_and_update` | Simple |
| 13 | UpdateOffset | `update_offset` L924 | ✅ 位点写回 | `grpc_offsets_query_and_update` | Simple |
| 14 | QueryOffset | `query_offset` L972 | ✅ 位点查询 | `grpc_offsets_query_and_update` | Simple |
| 15 | PullMessage | `pull_message` L1019 | 🟡 流式拉取 + `next_offset` + 状态帧；无服务端挂起（与 5.x 代理一致） | `grpc_pull_message_by_offset` | — |
| 16 | RecallMessage | `recall_message` L1070 | ✅ 取消延时消息（按 recall handle） | `grpc_recall_delay_message_and_sync_lite_subscription` | — |
| 17 | SyncLiteSubscription | `sync_lite_subscription` L1099 | 🟡 记录 lite 订阅动作；未做配额/下发 | 同上 | — |

## 2. Admin（16 RPC）

| # | RPC | 实现（`grpc.rs`） | 语义 | Rust 测试 |
|---|---|---|---|---|
| 1 | AdminSendMessage | `admin_send_message` L1610 | ✅ 直接 append | `grpc_admin_service_queries_and_sends` |
| 2 | DescribeTopicStatus | `describe_topic_status` L1681 | ✅ 队列/消息统计 | 同上 |
| 3 | GetTopicRoute | `get_topic_route` L1709 | 🟡 返回 route JSON，broker 地址使用 gRPC advertise（4.x 消费方应使用 Remoting 地址） | `grpc_admin_service_queries_and_sends` |
| 4 | GetProxyRuntimeStats | `get_proxy_runtime_stats` L1751 | ✅ 版本/名称/队列 | 同上 |
| 5 | ListSubscription | `list_subscription` L1782 | ✅ 组订阅列表 | `grpc_admin_accumulation_and_subscriptions` |
| 6 | DescribeGroupAccumulation | `describe_group_accumulation` L1834 | ✅ 积压/位点 | 同上 |
| 7 | QueryMessage | `query_message` L1900 | 🟡 按 key/msgId 的有限查询 | `grpc_admin_service_queries_and_sends`（间接） |
| 8 | ListConsumerConnection | `list_consumer_connection` L1982 | ✅ 在线消费者 | `grpc_admin_consumers` |
| 9 | GetConsumerRunningInfo | `get_consumer_running_info` L2010 | 🟡 基础信息，无完整 running info | 同上 |
| 10 | DescribeSubscription | `describe_subscription` L2113 | ✅ 组订阅描述 | `grpc_admin_accumulation_and_subscriptions` |
| 11 | DeleteSubscription | `delete_subscription` L2177 | ✅ 删除组订阅 | 同上 |
| 12 | QueryTimeSpan | `query_time_span` L2199 | ✅ 最早/最晚存储时间 | `grpc_admin_service_queries_and_sends` |
| 13 | PrintThreadStackTrace | `print_thread_stack_trace` L2288 | ⚪ 降级：返回受理状态，不打印 broker 线程栈 | `grpc_admin_degraded_commands` |
| 14 | VerifyMessage | `verify_message` L2319 | ⚪ 降级：基础校验，不含消费验证回执 | 同上 |
| 15 | ChangeLogLevel | `change_log_level` L2342 | 🟡 仅调整请求级日志过滤 | `grpc_admin_change_log_level` |
| 16 | ResetGroupOffset | `reset_group_offset` L1956 | ✅ 位点重置 | `grpc_admin_*` |

### 2.1 4.9.8 管理请求码（Remoting）

| 码 | 名称 | 状态 |
|---|---|---|
| 21 | GET_ALL_TOPIC_CONFIG（`topicConfigTable`） | ✅ R648 |
| 22 | GET_TOPIC_CONFIG_LIST（按 `topicList` 过滤） | ✅ R648 |
| 23 | GET_TOPIC_NAME_LIST | ✅ R648 |
| 224 | GET_TOPICS_BY_CLUSTER | ✅ R648 |
| 303 | QUERY_CONSUME_TIME_SPAN | ✅ R649 |
| 321 | QUERY_CONSUME_QUEUE | ✅ R649 |
| 38 | GET_CONSUMER_LIST_BY_GROUP | ✅ 既有（R651 回归） |
| 315 | VIEW_BROKER_STATS_DATA（SEND_NUMS/CONSUME_NUMS） | ✅ R651 |
| 328 | GET_ALL_PRODUCER_INFO（ProducerTableInfo） | ✅ R657 |
| 329 | DELETE_EXPIRED_COMMITLOG（retention trim） | ✅ R661 |
| 317 | GET_BROKER_CONSUME_STATS（ConsumeStatsList） | ✅ R662 |
| 307 | GET_CONSUMER_RUNNING_INFO | 🟡 R663 降级（离线 206 / 在线明确拒绝） |

## 3. 官方 SDK 冒烟覆盖（`tools/sdk-smoke`）

| 客户端 | 覆盖 | 结果 |
|---|---|---|
| `Smoke`（Producer + SimpleConsumer） | 发送 3、收 3、ack、QueryRoute/QueryAssignment/Heartbeat/Telemetry/Offsets | SDK_SMOKE_OK |
| `PushSmoke`（Producer + PushConsumer） | push 收 3、自动 ack、长轮询 | PUSH_SMOKE_OK |
| `PushRetrySmoke` | 首次 FAILURE → `ChangeInvisibleDuration` → 第 2 次 SUCCESS | PUSH_RETRY_SMOKE_OK |
| `PushDlqSmoke`（FIFO 组） | 3 次失败 → `ForwardMessageToDeadLetterQueue` → 从 `%DLQ%` 读回 | PUSH_DLQ_SMOKE_OK |

一条命令：`scripts/sdk-smoke.sh all`（4.9.8 Remoting + 5.x gRPC 全绿）。

## 4. G1–G20 收官状态

| ID | 主题 | 状态 |
|---|---|---|
| G1 | NameServer 动态注册与路由 | ✅（版本通知留 M2.4） |
| G2 | CommitLog 文件格式 | 🟢 R650–R660 导入/导出 + R666 真实数据验证 + R667 导入→mq-rust→4.9.8 消费闭环 |
| G3 | 刷盘语义 | ✅（组提交留 M7） |
| G4 | checkpoint/abort | 🟢 R664 abort/checkpoint + R665 管理面 + R668 快照快速启动（需显式 checkpoint） |
| G5 | 4.9.8 请求码补全 | ✅ |
| G6 | 消费位点/读扩散 | ✅ |
| G7 | Raft/TC fsync | ✅（掉电验证留 M7） |
| G8 | 快照追赶 | ✅ |
| G9 | 批量写 physical_offset | ✅（已修） |
| G10 | 主从 quorum | 🟡 存储层分叉截断已验证（R659）；多节点真实分叉未验证 |
| G11 | 批量锁 | ✅ |
| G12 | 重试退避 | ✅ |
| G13 | `SCHEDULE_TOPIC_XXXX` | 🟢 R652 镜像写入 + R653 启动恢复 + R654 取消墓碑；retention 联动待做 |
| G14 | Trace `TraceBean/TraceContext` | 🟢 R669 导出 + R676 trace topic 接收/索引；专用读取接口待做 |
| G15 | `plain_acl.yml` | 🟢 R655 兼容 + R656 管理命令（17/215/200/207）需 admin；其余命令待纳入 |
| G16 | 管理请求码 10+ | 🟢 清单全部有响应；307 为降级实现 |
| G17 | mq-client | 🟢 4.9.8 SDK 互操作已验证 |
| G18 | 5.x gRPC + SDK | ✅ 17/17 + 16/16 + 认证/授权/热加载 + 4 个 SDK 客户端 |
| G19 | 部署清单接线 | 🟢 probes + `/ready` + 3 节点集群 + 崩溃/失联演练；分区脚本需多主机（R673），K8s 多节点待补 |
| G20 | 容器矩阵 | 🟢 Docker 单机 + k3s 单节点；多节点未验证 |

## 5. 收官剩余清单（按价值排序）

| 优先级 | 事项 | 关联 |
|---|---|---|
| P2 | 4.9.8 迁移：导入→mq-rust→SDK 消费闭环/百万级验证 | G2 |
| P2 | 307 客户端代理由（请求关联表） | G16 |
| P2 | schedule 副本/墓碑的 retention 清理 | G13 |
| P2 | 其余管理命令纳入 admin 校验 | G15 |
| P2 | 主从分叉尾部截断 | G10 |
| P3 | Trace 结构（G14）、3 节点容器矩阵（G20）、快照定期化/百万级基准 | — |

---

**结论**：5.x 协议面（17 Messaging + 16 Admin）与官方 SDK 主链路已完整验证；剩余差距集中在 4.9.8 生态工具（迁移/管理码）与 4.9.8 存储细节（延时 topic、Trace、ACL 格式），以及多节点容器矩阵。
