# 消息语义与功能面审计（2026-12）

> 审计对象：`F:\DSH-code\mq-rust`（当前工作区代码，非历史文档）
> 对标基线：apache/rocketmq 4.9.8 Remoting 语义；5.x 专属能力单独判定
> 审计方式：只读代码，逐项 grep/读函数，不复用 `docs/` 的结论；凡是文档与代码冲突，以代码为准
> 结论先行：**4.9.8 的"协议形状"基本齐（命令码、消息编码、Half/Op 主题、18 级延时表、%RETRY%/%DLQ% 命名），但"语义内核"有 6 处会导致真实业务错账或重复消费**——位点未找到返回 0、重试无退避阶梯、顺序锁是假锁、延时消息不进 SCHEDULE_TOPIC、SQL92 数字/字符串不互转、Trace 结构非 TraceBean。5.x 的 POP/SimpleConsumer/LiteTopic/TimerWheel 全部不存在；`mq-proxy` 是自定义 proto 转发器，不是 5.x Proxy 数据面。

---

## 0. 审计范围与读过的证据

| 文件 | 行数 | 本次实际读取 |
|---|---|---|
| `crates/mq-txn/src/lib.rs` | 148 | 全文 |
| `crates/mq-broker/src/server.rs` | 1965 | 全文（分 4 段） |
| `crates/mq-broker/src/store.rs` | 3794 | 事务/延时/位点/恢复/消费注册相关段落 + 函数索引 |
| `crates/mq-broker/src/tc.rs`、`tc_outbox.rs` | 89 / 143 | 全文 |
| `crates/mq-broker/src/connections.rs`、`inbox.rs`、`audit.rs`、`acl.rs`、`hmac.rs` | 55/86/66/242/153 | 全文 |
| `crates/mq-broker/src/filter.rs`、`trace.rs` | 373 / 409 | 全文 |
| `crates/mq-broker/src/admin.rs`、`main.rs`（参数/后台线程）、`grpc.rs`、`bin/mq-proxy.rs` | 777/930/296/108 | admin 全文；main 参数区+事务/延时/ACL 线程；grpc/mq-proxy 关键段 |
| `crates/mq-protocol/src/{lib,header,message}.rs` | 17k/301/342 字节 | header/message 全文；lib 的命令码/响应码段 |
| `crates/mq-namesrv/src/server.rs` | 583 | `handle_command` 全文 |
| `crates/mq-broker/proto/admin.proto` | - | 全文（package + 6 个 rpc） |

未读（不在本次功能语义范围）：`store.rs` 的 commitlog/CQ 底层实现细节、`mq-raft`、`mq-tc`、`mq-store`、metrics/Grafana。

---

## 1. 功能矩阵

判定口径：**一致**=行为与 RocketMQ 等价；**近似**=语义方向对但有可感知细节差；**差异**=同一输入会产生不同业务结果；**缺失**=无实现。

### 1.1 事务消息

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| Half 主题 | `RMQ_SYS_TRANS_HALF_TOPIC`，queueId 固定 0，改写 `REAL_TOPIC`/`REAL_QID` | 主题常量一致；改写 `REAL_TOPIC`/`REAL_QUEUE_ID`/`REAL_QUEUE_OFFSET`，queue 0 | 近似（属性名 `REAL_QID` 被写成 `REAL_QUEUE_ID`，外部工具按 Java 常量读会取不到） | `crates/mq-txn/src/lib.rs:11`；`crates/mq-broker/src/store.rs:1996-2034` |
| Half 消息真实落盘 | Half 也写 CommitLog，可被 CQ 检索 | 是：`append_internal(half_msg, true)`，单测验证 `read(HALF_TOPIC,0,0,10)` 能读到 | 一致 | `store.rs:2023`、`store.rs:3711-3737` |
| Op 主题 | `RMQ_SYS_TRANS_OP_HALF_TOPIC` 记录 commit/rollback 偏移 | 写入 Op 主题消息，body 为 `"{half_msg_id}:{state}"`，属性 `HALF_MSG_ID`/`HALF_STATE` | 近似（body/属性格式自定义，非 Java 偏移记录格式） | `store.rs:2238-2249`；`crates/mq-txn/src/lib.rs:13` |
| END_TRANSACTION | code 37，`commitOrRollback`=8 提交 / 12 回滚 / 其他=未知 | 完全一致（8/12/其他只记日志） | 一致 | `crates/mq-broker/src/server.rs:1594-1724` |
| 提交物化 | 读 Half → 以原 topic/queue 重新落盘 → 客户端可见 | `commit_half` 从内存 half 表取原消息 `append`，并从 half 表移除 | 一致 | `store.rs:2043-2056` |
| 回查请求 | Broker 主动下发 `CHECK_TRANSACTION_STATE(39)`，body=Half 消息，带 `fromTransactionCheck=true` | 完全同一形状，另带 `transactionId`/`msgId`/`tranStateTableOffset`/`producerGroup`/`topic`/`queueId` | 一致 | `crates/mq-broker/src/main.rs:507-537` |
| 回查前提 | 按 `PGROUP` 找生产者连接 | 需要消息属性 `PGROUP`，为空则**静默跳过**（永不回查，只能等 4h 超时） | 差异（非 Java 客户端/属性丢失即挂死） | `main.rs:511-515` |
| 回查参数默认 | 回查间隔 60s、最多 15 次、Half 超时 4h（基线口径见 `docs/research/rocketmq-architecture-notes.md:213`） | `tx_check_interval_ms=60_000`、`tx_check_backoff_ms=60_000`、`tx_check_max=15`、`tx_timeout_ms=14_400_000` | 一致（默认值层面） | `main.rs:30-37`；`docs/rounds/R291-tx-defaults.md:4` |
| 回查次数计数 | 次数随消息持久化，达到上限即丢弃/回滚 | `check_count` 只在 **`producers.send` 成功**时 +1；连不上生产者则永不耗尽 | 差异（生产者长期不在线 → Half 挂到 4h 才回滚） | `store.rs:2138-2154`、`store.rs:2160-2165`、`main.rs:526-527` |
| 首次回查时机 | 超过 `transactionTimeOut`(6s) 的消息在下一个 60s 周期被回查 | `due_half(min_age=check_interval=60s)`，且循环先 sleep 60s → 实际首次回查在 60–120s | 近似（首查晚 ≤60s） | `store.rs:2138-2151`、`main.rs:509-510` |
| 超时处理 | 4.9 只有"次数耗尽"；4h 为 5.x 口径 | 独立线程每秒扫 `expire_half(4h)` 强制回滚 | 近似（多了一条 4.9 没有的强制超时） | `main.rs:557-581`、`store.rs:2078-2092` |
| Half 恢复 | 启动扫描 Half 主题重建事务表 | 独立 `half` WAL 回放 `prepared/committed/rolled_back` 事件；同时从 OP 主题重建 `op_done` | 一致（实现手段不同） | `store.rs:668-694`、`store.rs:790-811`、`store.rs:832-841` |
| 事务状态机 | 隐式（Half 表 + Op 表） | `mq-txn` 里有完整 `TxState/TxRecord` CAS 状态机，但**broker 只用了两个常量**，`TxRecord/TxState` 只在自身单测出现 | 差异（死代码；状态语义分散在 `HalfEntry` 存在性 + `op_done` 集合） | `crates/mq-txn/src/lib.rs:16-111`；broker 侧仅 `store.rs:832/2008/2231/2240`、`admin.rs:543` |
| 事务告警/审计 | 无 broker 侧审计 | `audit.rs` JSONL：`tx.prepare/tx.commit/tx.rollback/tx.check/tx.timeout/tx.exhausted/tx.reconcile_*` | 附加能力（超出 RocketMQ） | `crates/mq-broker/src/audit.rs:16-43`、`server.rs:780/1657/1703`、`main.rs:531/547/573` |
| TC 对账 | 无此概念 | 自研 TC（HTTP）+ 本地 outbox：Broker 先写 Half，再把 prepare/commit/rollback 排给 TC；`reconcile_once` 每 2s 用 TC 状态收口 | 附加能力（非 RocketMQ 语义，双写非 2PC） | `server.rs:144-175`、`server.rs:201-214`、`crates/mq-broker/src/tc_outbox.rs:58-117`、`tc.rs:26-88` |
| outbox 可靠性 | - | 无限重试（200ms 间隔、单 worker 串行、失败即阻塞队头）、只 `flush` 不 `fsync`、journal 无压缩 | 差异（长期运行会无限增长 + 卡队头） | `tc_outbox.rs:88-106`、`tc_outbox.rs:50-55`、`tc_outbox.rs:8-9` |

### 1.2 延时 / 定时

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 18 级延时表 | `1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h` | 逐项一致（1000…7_200_000ms，1..18） | 一致 | `server.rs:1813-1836`；单测 `server.rs:1902-1910` |
| level 0 / 非法 level | 0 表示不延时；超范围按实现钳制（**未验证** 4.9.8 具体钳制点） | `0`/负数/`>18` 全部 `None` → 立即投递 | 差异（`>18` 直接变普通消息） | `server.rs:625-627`、`server.rs:656`、`server.rs:1833` |
| 存储模型 | 改写 topic 为 `SCHEDULE_TOPIC_XXXX`、queueId=level-1，保留 `REAL_TOPIC`/`REAL_QID` | **没有 SCHEDULE_TOPIC**：消息进进程内 `delayed: HashMap`，另写 `delay` WAL；到期后直接 `append` 到原 topic | 差异（管理面、retention、统计、队列级可见性全不同） | `store.rs:523`、`store.rs:2094-2120`、`grep SCHEDULE_TOPIC` 零命中 |
| 调度线程 | 每延时级别一个 `DeliverDelayedMessageTimerTask`（秒级） | 单 tokio 任务每 200ms 扫全部到期项 | 近似（200ms 精度，单线程全表扫描） | `main.rs:583-593` |
| `__STARTDELIVERTIME` | 4.9 客户端只作提示；5.x TimerWheel 用绝对时间戳 | 读绝对毫秒，`>now` 时优先于 DELAY，`≤now` 回落 level | 近似（借 4.9 协议实现 5.x 式任意时间，无 TimerWheel/TimerLog、无 24h 上限） | `server.rs:628-630`、`server.rs:654-656` |
| 到期时间精度 | 秒级（level 表按秒） | 毫秒级判定，实际抖动 ≈200ms | 近似（更精细） | `main.rs:586-587` |
| 重启恢复 | SCHEDULE_TOPIC 消息由 store 恢复 | `delay` WAL 回放 `scheduled/delivered` 事件 | 一致（自洽） | `store.rs:780-789`、`store.rs:2122-2135`、单测 `store.rs:3570-3590` |
| 投递前不可见 | 目标 topic 的 maxOffset 不变 | 相同（只进 `delayed` 表，不进 topic） | 一致 | `store.rs:2094-2100`、`store.rs:2514-2524` |
| 延时消息的 send 响应 | 返回 SCHEDULE 队列的真实 `queueOffset` 与物理 offset msgId | 固定返回 `msg_id=offset_msg_id(port,0)`、`queue_id=0`、`queue_offset=0` | 差异（客户端拿到的 msgId 是常量，不可用于查询/轨迹关联） | `server.rs:656-692` |
| 属性清理 | 到期投递时清 `DELAY` 等延时属性 | 原样保留 `DELAY`/`__STARTDELIVERTIME` 属性 | 差异（消费者可见脏属性） | `store.rs:2102-2120`（无属性改写） |

### 1.3 顺序消息

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| Broker 侧队列锁 | `LOCK_BATCH_MQ(41)` 由 `RebalanceLockManager` 真锁（group+topic+queue → clientId，30s 租约），`UNLOCK_BATCH_MQ(42)` 释放 | 把请求里的 `mqSet` **原样回显**为 `lockOKMQSet`；unlock 直接 SUCCESS | 差异（假锁：两个消费者可同时"锁"同一队列 → 顺序消费双消费） | `server.rs:1248-1264` |
| 队列选择 | 客户端 `MessageQueueSelector` 按 key 选队列（broker 不参与） | 无 Rust 客户端；Java 客户端可自行选队列，broker 无干预 | 一致（本来就在客户端） | `crates/mq-client/src/lib.rs:1-24`（脚手架，`send` 为空实现） |
| 顺序消费约束 | 消费端单线程 + 队列锁；broker 无 order 标记 | `TopicConfig.order` 字段存在但 broker 从未读取，无 `MessageRequestMode`/order 分支 | 差异（无法表达"顺序 topic"） | `crates/mq-common/src/lib.rs:84`、`grep MessageRequestMode` 零命中 |
| 顺序失败重试 | 回到**原队列**，无退避阶梯 | 固定 `queue_id=0` 立即重投 | 差异（顺序被破坏） | `server.rs:1755-1765` |

### 1.4 消费（模式 / 长轮询 / 位点 / 重试 / DLQ）

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 集群/广播识别 | 客户端 `messageModel` 上报，广播位点在客户端本地文件 | HEART_BEAT 记录 `messageModel`；`UPDATE_CONSUMER_OFFSET` 对广播组直接跳过 | 一致（近似等价做法） | `server.rs:1506-1524`、`server.rs:1126-1130`、`store.rs:2315-2331` |
| 位点查询（未找到） | 返回 `QUERY_NOT_FOUND(22)`，客户端据此走 `CONSUME_FROM_LAST/FIRST` | 永远 `SUCCESS` + `offset=0`，且协议层**没有** `QUERY_NOT_FOUND` 常量 | 差异（高危：新消费组/重置后 `CONSUME_FROM_LAST_OFFSET` 会从 0 全量重放历史） | `server.rs:1101-1116`、`store.rs:2619-2630`、`crates/mq-protocol/src/lib.rs:373-389` |
| 位点提交 | `UPDATE_CONSUMER_OFFSET`；pull 请求可带 `FLAG_COMMIT_OFFSET` 顺带提交 | 仅 `UPDATE_CONSUMER_OFFSET`；`commitOffset` 被解析但未使用 | 近似（少一条提交路径，崩溃最多回退一个客户端提交周期） | `server.rs:1117-1142`、`crates/mq-protocol/src/header.rs:150`、`server.rs:1006-1011` |
| 位点持久化 | `consumerOffset.json` 周期落盘 | `offsets` CommitLog 逐条追加、启动回放、周期压缩 | 一致 | `store.rs:760-773`、`store.rs:2799-2817` |
| Push/Pull | Push 是客户端长轮询 Pull | 服务端只有 Pull，push 由客户端轮询实现 | 一致 | `server.rs:1005-1100` |
| 长轮询上限 | `brokerSuspendMaxTimeMillis` 默认 15s | 停机等待被 clamp 到 **1s**（`suspend_timeout_millis.clamp(1,1000)`） | 差异（空拉 QPS 放大 15 倍；属于 R2 遗留限制） | `server.rs:1016-1025` |
| 唤醒机制 | 每个队列独立 wait list | 全局 `Notify`，任意消息 append 唤醒所有等待者 | 近似（惊群） | `store.rs:1694`、`store.rs:2424-2426` |
| 位点越界 | 返回 `PULL_OFFSET_MOVED` + 纠正后的 `nextBeginOffset` | 静默 clamp 到 [base, len]，从不返回 `PULL_OFFSET_MOVED` | 差异（retention 丢数据后消费端不知道，可能重复/漏读） | `store.rs:2460`、`store.rs:2508`、`grep PULL_OFFSET_MOVED` 仅在 `mq-protocol/src/lib.rs:386` 定义 |
| pull 响应字段 | `minOffset` 为真实最小位点、`suggestWhichBrokerId` 有意义 | `min_offset: 0` 硬编码；`suggest_which_broker_id: 0` | 差异（低） | `server.rs:1080-1086` |
| 订阅回退 | 客户端每次 pull 都带 subscription | pull 未带 subscription 时回退到 HEART_BEAT 存储的订阅 | 附加能力 | `server.rs:1027-1035`、`store.rs:2307-2313` |
| 重试主题命名 | `%RETRY%{group}` | 相同 | 一致 | `server.rs:1753` |
| 重试阶梯 | `delayLevel = 3 + reconsumeTimes`（10s 起递进到 2h） | **立即重投**，无任何延迟 | 差异（高危：消费失败会毫秒级打满重试直至 DLQ） | `server.rs:1737-1765`（无 schedule_delay 调用）；对比 `store.rs:2094` |
| 重试队列 | 重试主题 1 个队列 | 固定 `queue_id=0`，但 namesrv 对该 topic 返回 `--queues`(默认 8) 个队列 | 差异（客户端 7 个队列空拉） | `server.rs:1758`、`crates/mq-namesrv/src/server.rs:428-441` |
| DLQ 命名/阈值 | `%DLQ%{group}`，`reconsumeTimes >= maxReconsumeTimes` 进死信（默认 16） | `next_retry > max`（默认 16 → 第 17 次）→ `%DLQ%` | 近似（阈值差 1） | `server.rs:1732-1755`、`server.rs:608-621` |
| 重试计数 | 计数在消息属性里 | 独立 `retry_counts` map + `retry` WAL，按 **originMsgId** 递增 | 近似（可跨消息持久，语义自洽） | `store.rs:2556-2568`、`store.rs:775-779` |
| 消费进度统计 | `GET_CONSUME_STATS` 返回真实 TPS | 返回 `consumeTps: 0.0`、`lastTimestamp=now` | 近似（mqadmin 能看到 diff，TPS 恒 0） | `server.rs:1270-1305` |
| 幂等消费 Inbox | 无 | 额外 HTTP `POST /inbox/{group}/{msg_id}`，broker 不自动调用 | 附加能力 | `crates/mq-broker/src/inbox.rs:44-58`、`admin.rs:130-150` |

### 1.5 过滤（Tag / SQL92）

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 属性串编码 | `\u0001` 分隔 k/v、`\u0002` 分隔 pair | 同 | 一致 | `crates/mq-protocol/src/message.rs:12-13`、`filter.rs:23-34` |
| Tag 表达式 | `*`/空=全匹配，`A \|\| B` | 同；额外把消息 `TAGS` 也按 `\|\|` 切分 | 近似（多 tag 消息行为不同） | `server.rs:1790-1811` |
| SQL92 语法面 | 比较、AND/OR/NOT、括号、IS [NOT] NULL、[NOT] IN、[NOT] BETWEEN、字符串/数字/布尔 | 全覆盖（`tokenize` + `parse_or/and/not/primary`） | 一致（语法子集） | `filter.rs:56-260`；矩阵单测 `filter.rs:356-372` |
| 数字/字符串常量互转 | 一侧是数字、另一侧是字符串常量时按数字比较 | 一侧可解析、另一侧不可 → 直接 `false` | 差异（`price = '150'` 在 mq-rust 恒不匹配） | `filter.rs:278-292` |
| 数字字面量 | 支持小数、（Java 侧）double 解析 | 支持 `-`/数字/`.`；**不支持科学计数法**（`1.5e3` 会被切成 `Num`+`Ident` 解析失败→false） | 差异（低） | `filter.rs:109-117` |
| 整数精度 | 整数按 Long 比较 | 一律 `f64`，>2^53 丢精度 | 差异（低） | `filter.rs:264-319` |
| 生效开关 | 需 broker `enablePropertyFilter=true`，且订阅 `expressionType=SQL92` | 只看 `expressionType`，无开关 | 近似（默认即开，比 RocketMQ 宽松） | `server.rs:1032-1047` |
| 属性过滤器（Java SDK 类过滤） | `classFilterMode` + `filterClassSource` 白名单 | 未实现（`PULL` 里 `sys_flag` 解析后未使用） | 缺失 | `crates/mq-protocol/src/header.rs:133`、`server.rs:1006` |
| CQ tag hash | CQ 条目带 tag hash 供预过滤 | `tag_hash: 0` 恒定，无 CQ 级过滤 | 差异（性能，非语义） | `store.rs:1985-1989` |

### 1.6 消息轨迹

| 能力 | RocketMQ 4.9.8 / 5.x 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 数据结构 | `TraceContext`{traceType, groupName, costTime, status, traceBeans[]} + `TraceBean`{msgId, tags, keys, storeHost, clientHost, costTime, msgType, success, retryTimes…} | 扁平 `TraceEvent`{event, msg_id, topic, queue_id, queue_offset, group, timestamp} | 差异（无 TraceBean/TraceContext，官方控制台/TraceView 无法解析） | `crates/mq-broker/src/trace.rs:17-27` |
| 采集点 | 客户端 TraceDispatcher 上报（Pub/Sub 前后两条） | Broker 自采：`send`/`pull`/`dlq`/`tx_prepare`/`tx_commit`/`tx_rollback` | 差异（生产/消费各只有一条，无 costTime、无 before/after 配对） | `server.rs:743-761`、`server.rs:1049-1058`、`server.rs:768-775`、`server.rs:1640-1647`、`server.rs:1694` |
| Trace Topic | 消息写入 `RMQ_SYS_TRACE_TOPIC`，body 为 TraceContext 编码 | 可镜像到同名 topic，但 body 是 `serde_json(TraceEvent)`，属性只有 `TRACE_EVENT`/`MSG_ID` | 差异（主题名一致，内容不兼容）；且需显式 `--trace-topic` 才启用 | `trace.rs:200-231`、`main.rs:197-199` |
| 持久化 | 由普通消息存储承担 | 内存环形队列（默认 1 万）+ JSONL 异步写 + 单文件轮转（只留 `.1`）+ 采样 | 附加能力/差异（轮转仅 1 个历史文件） | `trace.rs:36-106`、`trace.rs:146-193`、`trace.rs:29-34` |
| 查询接口 | 客户端 TraceView（读 trace topic） | Broker HTTP：`/traces`、`/traces/page`、`/trace/{msg_id}` | 附加能力 | `admin.rs:190-275` |
| 采样语义 | 客户端按采样率上报 | `--trace-sample-rate>1` 时**连内存也不记**（注释却写"every event stays in memory"） | 注释与实现不符 | `trace.rs:159` vs `trace.rs:245-253` |
| 事务轨迹的 topic 字段 | 有真实 topic | `tx_rollback` 记 `topic=""`、`offset=0`，`msg_id` 塞的是 tx_id | 差异（低） | `server.rs:1694` |

### 1.7 ACL / 安全

| 能力 | RocketMQ 4.9.8 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 签名算法 | `Base64(HMAC-SHA1(secret, 排序后的 extFields 值拼接 + body))`，`Signature` 不参与 | 同算法，自研 SHA1/HMAC/Base64（无外部依赖），单测含已知向量 | 一致（细节：是否排除 `AccessKey` 字段**未验证**） | `crates/mq-broker/src/hmac.rs:4-114`、`server.rs:1852-1869`、`server.rs:542-571` |
| 策略文件格式 | `plain_acl.yml`（YAML），字段 `accounts[].{accessKey, secretKey, whiteRemoteAddress, admin, defaultTopicPerm, defaultGroupPerm, topicPerms, groupPerms}` | **JSON**：`{accounts:[{accessKey, secretKey, whiteRemoteAddress, permissions:[{topic, group, perm}]}]}` | 差异（线上 ACL 文件不能直接加载） | `acl.rs:1-41`、`acl.rs:57-65` |
| 权限词汇 | `DENY`/`PUB`/`SUB`/`ANY` | `DENY`/`WRITE`/`READ`/`ANY`/`ALL`（大小写不敏感） | 差异（PUB≠WRITE 词汇，运维易错） | `acl.rs:92-98` |
| 默认权限 | `defaultTopicPerm`/`defaultGroupPerm`（默认 DENY） | 无默认权限：账号没有匹配规则即拒绝（等价 DENY，但不可配） | 近似 | `acl.rs:78-135` |
| admin 账号 | `admin: true` 可执行管理命令 | 无 admin 概念 | 差异 | `acl.rs:22-31`（无 admin 字段） |
| 通配/网段 | `*` 通配、IP/CIDR | `*`、前缀 `abc*`、IPv4/IPv6 CIDR | 近似（多支持前缀通配） | `acl.rs:142-188` |
| 授权覆盖面 | 按 `AccessKey` 的 topic/group 权限逐命令校验，含管理命令 | 只在 `SEND*/PULL/QUERY_MESSAGE` 上做 topic(+group) 授权；其余命令只要签名有效即通过 | 差异（任何有效账号可 `deleteTopic`：`server.rs:1306-1318` 无授权） | `server.rs:493-541`、`server.rs:1306-1318` |
| 热更新 | 文件变更后重载（有 reload 机制） | 每 5s 重新解析文件（失败保留旧策略） | 一致 | `main.rs:299-310` |
| AccessKey 白名单（简化模式） | 无 | `--acl-access-keys` 只校验 AccessKey 存在 | 附加能力 | `server.rs:572-582`、`main.rs:311-322` |
| TLS/mTLS | 4.9 Broker 无内置 TLS（多靠前置代理/SslContext） | rustls 服务端 TLS + `WebPkiClientVerifier` mTLS + 证书热重载（`--tls-reload-ms`） | 附加能力 | `server.rs:341-383`、`server.rs:180-199` |
| 审计日志 | 无 | `audit.rs` JSONL（仅事务事件） | 附加能力 | `audit.rs:16-43` |
| 只读/栅栏 | 无（主从靠 brokerId 路由） | `read_only` 拦截 SEND/BATCH/END_TRANSACTION，返回 `NO_PERMISSION`；`/fence` 可置位 | 附加能力 | `server.rs:462-475`、`admin.rs:151-180` |

### 1.8 管理面

| 能力 | RocketMQ 行为 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| HTTP 管理端点 | 无（只有 Remoting） | 27 个端点：`/health`、`/version`、`/stats`、`/replica`、`/tx`、`/tx/op`、`/tx/{id}/commit`、`/tx/{id}/rollback`、`/traces`、`/traces/page`、`/trace/{id}`、`/index/query`、`/inbox/{g}/{m}`、`/fence`、`/snapshot`、`/compact`、`/raft/*`、`/controller/*` | 附加能力 | `admin.rs:125-770` |
| `mqadmin topicList` | code 206/21 | 206 由 namesrv 静态返回；21 返回 store 里的 topic + `TBW102` | 近似（无真实 topic 元数据） | `crates/mq-namesrv/src/server.rs:442-450`、`server.rs:1332-1345` |
| `mqadmin updateTopic` | code 17 | 建空 topic（不落元数据文件以外的元信息） | 近似 | `server.rs:1319-1331`、`store.rs:2749-2769` |
| `mqadmin deleteTopic` | 215 (broker) + 216 (namesrv) | broker 215 删内存 + CQ 目录；namesrv 216 删静态路由 | 近似（不改 admin_meta 之外的文件；CQ 目录删了但 commitlog 数据仍在） | `server.rs:1306-1318`、`store.rs:2771-2787`、`namesrv/server.rs:485-490` |
| `mqadmin topicStatus` | code 202 | 每队列 min/max/lastUpdate（`lastUpdateTimestamp` 用 now 伪造） | 近似 | `server.rs:1416-1441` |
| `mqadmin consumerProgress` | code 208 | 有 offsetTable，`consumeTps=0` | 近似 | `server.rs:1270-1305` |
| `mqadmin consumerConnection` | code 203 | 连接集 + 订阅表 + `consumeType/messageModel/consumeFromWhere` 常量 | 近似（`messageModel` 恒 1=集群，`language` 恒 JAVA） | `server.rs:1463-1505` |
| `mqadmin producerConnection` | code 204 | 连接集（`language=JAVA`、`version=409`） | 近似 | `server.rs:1442-1462` |
| `mqadmin subscriptionGroupList` | code 201 | 由 consumers/subscriptions/extra_groups 推导 | 近似 | `server.rs:1393-1415` |
| `mqadmin create/deleteSubscriptionGroup` | 200 / 207 | 有；元数据落 `admin_meta.json` | 一致 | `server.rs:1346-1392`、`store.rs:2676-2712` |
| `mqadmin getBrokerConfig` | code 26，返回全部配置 | 只返回 5 行（brokerName/brokerId/clusterName/brokerIP1/listenPort） | 差异（工具能跑，内容不全） | `server.rs:1160-1172` |
| `mqadmin brokerStatus` | code 28，真实 TPS/磁盘/版本 | 全 0 占位，版本号 `MQ_RUST_R2` | 差异 | `server.rs:1197-1224` |
| `mqadmin systemTopicList` | 304/305，含 TBW102/SELF_TEST/BENCHMARK/SCHEDULE/TRANS_HALF/OP_HALF/TRANS_CHECK_MAX/TRACE | 硬编码 5 项，且含测试残留 `%RETRY%full_link_consumer`；缺 `SCHEDULE_TOPIC_XXXX`、`RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC`、自测/压测主题 | 差异 | `server.rs:1143-1159`、`namesrv/server.rs:451-462` |
| `mqadmin clusterList` | 106 + namesrv 路由 | 单 broker 静态表 | 近似 | `server.rs:1173-1196`、`namesrv/server.rs:463-478` |
| `resetOffsetByTime` | code 32 (`SEARCH_OFFSET_BY_TIMESTAMP`) | **协议常量定义了但服务端从未处理** → 落到 `_` 返回 `REQUEST_CODE_NOT_SUPPORTED` | 缺失 | `crates/mq-protocol/src/lib.rs:350`、`server.rs:1783-1786` |
| `consumerStatus` / `queryMsgById` / ACL 管理命令 | 各自 request code | `handle_command` 无对应分支 → `REQUEST_CODE_NOT_SUPPORTED` | 缺失 | `server.rs:586-1787` 的 match 臂清单 |
| 长轮询专用 `MessageRequestMode`(POP) | 200050 系列 | 无 | 缺失 | `grep MessageRequestMode` 零命中 |

### 1.9 系统 Topic

| Topic | RocketMQ 用途 | mq-rust | 判定 | 证据 |
|---|---|---|---|---|
| `RMQ_SYS_TRANS_HALF_TOPIC` | Half 存储 | 真实写入（append_internal），恢复时也读；但对外可被普通客户端 `PULL`（无系统主题保护） | 近似 | `crates/mq-txn/src/lib.rs:11`、`store.rs:2008-2023`、`server.rs:1005`（pull 不校验主题） |
| `RMQ_SYS_TRANS_OP_HALF_TOPIC` | 事务 op 记录 | 真实写入，启动读 10 万条重建 `op_done` | 近似 | `store.rs:2240-2249`、`store.rs:832-841`、`store.rs:2264-2268` |
| `RMQ_SYS_TRACE_TOPIC` | 轨迹 | 仅 `--trace-topic` 时镜像，body=JSON，非常规 TraceContext | 差异 | `trace.rs:200-231`、`main.rs:197-199` |
| `SCHEDULE_TOPIC_XXXX` | 18 级延时消息本体 | **完全不存在**（grep 零命中） | 缺失 | `grep SCHEDULE_TOPIC` 全仓零命中 |
| `RMQ_SYS_TRANS_CHECK_MAX_TIME_TOPIC` | 回查计数超限归档 | 不存在 | 缺失 | 同上 |
| `TBW102` | 自动建 topic 模板 | 只在 topicList/systemTopicList 里硬编码，无路由模板语义 | 差异（仅名字对） | `server.rs:1148`、`server.rs:1334-1336`、`namesrv/server.rs:454` |
| `%RETRY%` / `%DLQ%` | 重试/死信 | 命名一致；但路由由 namesrv 静态给 8 队列，重试只写 queue 0 | 差异 | `server.rs:1750-1765`、`namesrv/server.rs:428-441` |
| 自测/压测主题（SELF_TEST、BenchmarkTest） | 系统主题 | 无 | 缺失 | 同上 |

---

## 2. 5.x 专属能力清单

| 能力 | 是否存在 | 证据 | 说明 |
|---|---|---|---|
| POP 消费（`ReceiveMessage`/`AckMessage`/`ChangeInvisibleDuration`/`QueryAssignment`） | **否** | 全仓 grep `POP`/`AckMessage`/`invisible` 仅命中 `replica_acked`、`acked` 等无关符号；`admin.proto` 无相关 rpc | 无 5.x POP 数据面 |
| SimpleConsumer 语义（不可见时间、逐条 ack、重投） | **否** | 同上；`PULL_MESSAGE` 无 invisible/ack 概念（`server.rs:1005-1100`） | 无 |
| LiteTopic（轻量 topic / 订阅关系动态化） | **否** | grep `LiteTopic` 零命中；`deploy/docker-compose.lite.yml` 是"轻量部署"，与 LiteTopic 无关 | 无 |
| TimerWheel / TimerLog / 任意时刻定时（5.x `TimerMessageStore`） | **否** | grep `TimerWheel`/`timer` 零命中；只有 `__STARTDELIVERTIME` + 200ms 扫描（`main.rs:583-593`） | 仅有"任意时间戳"的表层能力 |
| Proxy 数据面（`apache.rocketmq.v2`：SendMessage/ReceiveMessage/EndTransaction/Telemetry） | **否** | `crates/mq-broker/proto/admin.proto:3` = `mqrust.admin.v1`；6 个 rpc（Health/Stats/TxStatus/IndexQuery/SendMessage/PullMessage）；`bin/mq-proxy.rs:1-3` 自注释"not RocketMQ 5.x" | 只有自定义 gRPC 管理面+收发转发 |
| 5.x gRPC SDK 兼容 | **否** | 同上；官方 Java/C++ gRPC SDK 无法连 | 5.x 客户端只能走 4.x Remoting 子集 |
| 5.x Remoting 客户端（如 5.3.4 走 4.9 协议） | 部分（服务端自报 4.9.8） | `server.rs:1567-1570`（HEART_BEAT 响应 `version=409`）、`server.rs:1265-1269`（CHECK_CLIENT_CONFIG 409） | 5.x SDK 会按 4.9 行为工作，5.x 新语义不可用 |
| 5.x 事务（`EndTransaction` v2 字段） | 否 | 仅 4.9 的 code 37 + `commitOrRollback` 8/12 | 无 |
| 5.x 静态 Topic（`staticTopic`）/ `TopicMessageType` | 否 | grep 零命中 | 无 |
| Controller / DLedger 原生协议 | 否（自研 HTTP Controller） | `docs/rounds/R409`；`admin.rs:276-430` 全是 HTTP | 非 5.x 兼容 |

---

## 3. 差异清单（按影响排序）

工作量：S ≤ 1 人日、M ≤ 1 周、L > 1 周（含设计/回归）。

| # | 影响 | 差异 | 业务后果 | 修复建议 | 量 |
|---|---|---|---|---|---|
| 1 | **P0** | 位点查不到时返回 `offset=0` + `SUCCESS`（应为 `QUERY_NOT_FOUND`） | 新建消费组/重置位点后 `CONSUME_FROM_LAST_OFFSET` 失效，全量重放历史；重放再触发重试/死信 | 在 `mq-protocol` 增加 `QUERY_NOT_FOUND=22`，`QUERY_CONSUMER_OFFSET` 在无记录时返回该码；同时让 `store.query_offset` 返回 `Option<i64>` | S |
| 2 | **P0** | 重试无退避阶梯，且不区分顺序/并发 | 消费失败毫秒级连打，DLQ 秒级到达；顺序消费失败即乱序 | `CONSUMER_SEND_MSG_BACK` 改为 `schedule_delay(retry, now + delay_level(3+n))`（n=reconsumeTimes，clamp 18）；顺序消息重试回原队列 | M |
| 3 | **P0** | `LOCK_BATCH_MQ` 假锁（原样回显），无租约 | 两个消费者实例同时拿到同一队列 → 顺序消费双消费 | 实现 `RebalanceLockManager`（group+topic+queue → clientId，30s TTL，unlock 释放，重平衡过期）；补单测 | M |
| 4 | **P0** | 延时消息不进 `SCHEDULE_TOPIC_XXXX`、不改写 `REAL_TOPIC`/`REAL_QID` | 管理面/工具看不到延时中消息；retention 不覆盖；大批量延时全在内存；与 Java 端调试手段不兼容 | 落地 `SCHEDULE_TOPIC_XXXX`（queueId=level-1，属性 REAL_TOPIC/REAL_QID），读取后投递到原 topic 并清延时属性；保留现有 WAL 作为加速层 | L |
| 5 | **P1** | ACL 策略文件是 JSON、权限词汇 WRITE/READ，非 `plain_acl.yml` 的 PUB/SUB + admin/defaultPerm | 线上 ACL 文件不能复用，权限语义不可迁移 | 支持 YAML（或 JSON 兼容 YAML 子集）+ `PUB/SUB/ANY/DENY` + `admin`/`defaultTopicPerm`/`defaultGroupPerm`；保留旧格式兼容 | M |
| 6 | **P1** | Trace 为自定义 `TraceEvent`，非 `TraceContext`/`TraceBean`；采集点只有 send/pull | 官方控制台/自研 TraceView 无法消费；无法算端到端耗时（无 costTime/before-after 配对） | 在 `RMQ_SYS_TRACE_TOPIC` 写 RocketMQ 编码的 `TraceContext`（Pub/Sub 两类，含 TraceBean 字段）；JSONL 保留为运维侧副本 | L |
| 7 | **P1** | SQL92 数字/字符串常量不互转 | 同一表达式 Java 端匹配、Rust 端不匹配，灰度期数据分叉 | `compare_op`/`compare_eq`：单侧可解析为数字时按 RocketMQ 规则提升另一侧（失败再退化为字符串） | S |
| 8 | **P1** | 长轮询 clamp 1s | 空拉 QPS×15，客户端流控告警；idle 队列 CPU 偏高 | 用 `Notify` 挂起到 `min(suspendTimeoutMillis, 15_000)`，并改为 per-(topic,queue) 唤醒 | M |
| 9 | **P1** | 回查次数只在 send 成功时 +1 | 生产者离线时 Half 挂 4h，占用 pending 指标；无法按"15 次"收敛 | `mark_checked` 改为"尝试一次即计数"，发送失败也计数并按 backoff 重试 | S |
| 10 | **P2** | 延时/事务消息的 send 响应 `msgId`/`queueOffset` 是常量 0 | 客户端日志/告警里的 msgId 无法反查，轨迹关联断裂 | 返回真实物理 offset（延时消息返回 SCHEDULE 队列的 queueOffset+物理 offset），或在协议层保证唯一 | S |
| 11 | **P2** | 系统 topic 无读写保护（可 PULL/写入 HALF/OP 主题） | 半消息内容可能被普通消费者读到；误写会污染事务表 | 引入 `TopicValidator`（系统主题禁写、HALF/OP 禁消费，TRACE 只读） | S |
| 12 | **P2** | `PULL_OFFSET_MOVED` 从不返回、`minOffset` 恒 0 | retention 删除后客户端不纠正位点，出现静默漏读 | `read` 前比较 `offset < min`/`> max` 返回 `PULL_OFFSET_MOVED` + 纠正 `nextBeginOffset`；回填真实 `minOffset` | S |
| 13 | **P2** | 授权只覆盖 SEND/PULL/QUERY；管理命令只要签名有效即放行 | 任一持有 AK/SK 的账号可删 topic/删订阅组 | 给 200-215 命令加 `ADMIN` 权限位校验（配合 #5 的 admin 字段） | S |
| 14 | **P2** | Half/Op WAL 无压缩无清理；`op_done` 内存集合无界；启动只读 10 万条 op 记录 | 长期运行内存/磁盘单调增长，重启后 op_done 与磁盘不一致 | `half`/`op_half` WAL 定期 compact（按 op 水位）；`op_done` 改为按 offset 水位而非 msg_id 集合；启动分页读完 | M |
| 15 | **P3** | `mq-txn` 的 `TxRecord/TxState` 未被 broker 使用（死代码） | 状态机语义与真实实现分叉，后续改事务容易改错地方 | 要么让 broker 用 `TxRecord` 承载 half 状态，要么删除 `TxRecord/TxState` 只保留常量 | S |
| 16 | **P3** | TC outbox 无上限重试/单 worker/无 fsync/无压缩 | TC 长时间不可用时 outbox 卡死队头、journal 无限增长；掉电可能丢 op | 有界重试 + 死信队列 + `fsync`（可配）+ 定期 compaction；worker 与会话解耦 | M |
| 17 | **P3** | `systemTopicList` 硬编码且含测试残留 `%RETRY%full_link_consumer` | 运维误判；与 RocketMQ 系统主题集合不一致 | 用真实系统主题集合（TBW102/SELF_TEST/BENCHMARK/SCHEDULE/HALF/OP/CHECK_MAX/TRACE）替换 | S |
| 18 | **P3** | `GET_BROKER_CONFIG`/`GET_BROKER_RUNTIME_INFO` 内容不全、全 0 | `mqadmin brokerStatus`/`getBrokerConfig` 输出无参考价值 | 至少补 putTps/getTps、磁盘比、真实版本串 | S |

---

## 4. 文档声称 vs 代码实际

| 文档声称 | 代码实际 | 结论 |
|---|---|---|
| `README.md:79` "ACL/TLS/gRPC 🟡 … TLS/gRPC/group 权限未完成" | TLS/mTLS 已实现（`server.rs:341-383`、`178-199`）；group 权限已实现（`acl.rs:104-135`、`server.rs:523-540`）；gRPC 服务已实现（`grpc.rs:31-...`、`proto/admin.proto`） | **文档落后于代码**（这一点是"低估"而非夸大） |
| `docs/research/rocketmq-implementation-status.md:49,54,81` "gRPC 数据面/Proxy 未实现；Trace Topic 未完成" | gRPC Send/Pull 已存在（`grpc.rs:94-...`、`grpc.rs` 的 `PullMessage`）；`mq-proxy` 二进制存在（`bin/mq-proxy.rs`）；Trace Topic 镜像已存在（`trace.rs:196-231`） | **部分过时**：能力有了，但"非 5.x 官方 proto / 非 TraceContext"的保留意见仍成立 |
| `docs/research/mq-rust-gap-analysis.md:17` "广播模式未发现实现" | 广播模型已记录并跳过 broker 位点提交（`server.rs:1519-1523`、`server.rs:1126-1130`、`store.rs:2315-2331`，单测 `store.rs:2946`） | **过时** |
| `docs/research/mq-rust-gap-analysis.md:15` "轨迹为本地 JSONL，不是 RocketMQ Trace Topic" | 现已可镜像到 `RMQ_SYS_TRACE_TOPIC`（`trace.rs:200-231`），但内容仍是自定义 JSON | **仍基本成立**（措辞可更新） |
| `README.md:51` "顺序消息 ✅ 50 条有序"；`docs/03-功能图谱.md:135` "同 queue 严格顺序" | Broker 无真实队列锁（`server.rs:1248-1264` 回显）、无 order 语义、顺序重试固定 queue 0；"有序"只由客户端单线程+固定队列保证 | **夸大**（把 smoke 结果写成产品能力） |
| `docs/03-功能图谱.md:140` "重试消息 … 退避重试" | `CONSUMER_SEND_MSG_BACK` 立即 `append`，无任何延迟（`server.rs:1737-1765`） | **错误**（无退避） |
| `docs/03-功能图谱.md:188` "位点提交/查询/**重置**" | 无 reset 实现；`SEARCH_OFFSET_BY_TIMESTAMP(32)` 未处理（`mq-protocol/src/lib.rs:350`、`server.rs:1783`）；查询未找到返回 0 | **夸大** |
| `docs/03-功能图谱.md:192` "消息轨迹 生产/**存储**/消费三阶段可查" | 只有 send/pull/tx 事件，无"存储"阶段事件、无消费 ack（`trace.rs:17-27`、`server.rs:743/1049`） | **夸大** |
| `docs/03-功能图谱.md:241` "延时消息 4.x 18 级 + 任意（≤24h）" | 18 级表精确（`server.rs:1813-1836`）；任意时间戳无 24h 上限、无 TimerWheel（`server.rs:628-656`） | 18 级 ✅；"5.x 任意时间"只算表层 |
| `docs/03-功能图谱.md:246` "Tag/SQL92 ✅" | 语法子集覆盖，但数字/字符串常量互转缺失（`filter.rs:290-292`）、无 class filter、无 `enablePropertyFilter` 开关 | **需注明"子集"** |
| `docs/05-事务性设计.md:291,474` "check 15 次 / 60s / 4h" | 默认值完全一致（`main.rs:30-37`） | **一致** |
| `docs/rounds/R137-trace-rotation.md`（轮转） | 只保留 1 个历史文件（`.1`），无多份保留（`trace.rs:29-34,78-86`） | **需限定表述** |
| `trace.rs:159` 注释 "every event stays in memory" | 采样时直接 `return`，内存也不记（`trace.rs:245-253`） | **注释错误** |

---

## 5. 建议的下一步（≤8）

1. **先修 P0 语义**：#1 位点 `QUERY_NOT_FOUND`、#2 重试退避阶梯、#3 真实队列锁。这三项都不大（S/M/S），但直接决定"能不能给业务用"。（顺序主题/位点/重试三条链路一起做回归）
2. **延时消息落地 SCHEDULE_TOPIC_XXXX**（#4）：先做"写 SCHEDULE + 读取投递"的最小闭环，再决定是否引入时间轮；保留现有 WAL 做崩溃恢复，避免一次性大改。
3. **ACL 对齐 `plain_acl.yml`**（#5）并补 admin 权限位（#13）：这是"能否接现有 RocketMQ 集群配置"的硬门槛，建议与 mqadmin ACL 命令一起做。
4. **Trace 结构升级**（#6）：在 `RMQ_SYS_TRACE_TOPIC` 写 RocketMQ 兼容的 TraceContext（Pub/Sub 两条 + TraceBean 字段），JSONL 保留为运维副本；这样第三方控制台可直接读。
5. **补齐 4.9 管理面缺口**：`resetOffsetByTime(32)`、`consumerStatus`、`GET_BROKER_CONFIG` 全量、`systemTopicList` 真实集合（#17/#18）。工作量都不大，但直接影响"mqadmin 全绿"的对外承诺。
6. **明确 5.x 边界并写进 README**：POP/SimpleConsumer/LiteTopic/TimerWheel/官方 Proxy 均未实现（第 2 节），建议显式声明"仅 4.9.8 Remoting 子集 + 自定义 gRPC 管理面"，避免 5.x gRPC SDK 用户误接。
7. **清理/收敛内部债**：`mq-txn::TxRecord` 死代码（#15）、TC outbox 无界重试（#16）、half/op WAL 无压缩（#14）——建议在动事务主流程前先处理 #15，避免状态机与实现继续分叉。
8. **建一张"语义回归矩阵"**（可作为下一步的验收物）：把本文件 1.1–1.9 的每行转成一条集成测试（Java SDK 驱动 + broker 断言），特别是位点/重试/延时的跨重启用例，防止后续性能优化再次改坏语义。

---

## 附录 A：无法确认 / 未验证清单

| 项 | 原因 |
|---|---|
| `__STARTDELIVERTIME` 等在 4.9.8 broker 侧的精确处理（是否被 broker 读取） | 仓库内无 Java 源码，仅有 4.9.8 运行包；本条结论只描述 mq-rust 行为 |
| 延时 level `>18` 时 RocketMQ 的钳制点 | 未在仓库内找到可核对依据，按"差异"标注但保留 |
| ACL 签名是否排除 `AccessKey` 字段 | Java `AclClientRPCHook` 源码不在仓库；`docs/rounds/R69` 声称与 Java 客户端互通通过，故判为"一致（未验证细节）" |
| `DELETE_TOPIC_IN_BROKER=215` / `DELETE_TOPIC_IN_NAMESRV=216` 与 Java 常量的一致性 | 代码里是裸数字（`server.rs:1306`、`namesrv/server.rs:485`），未与 Java 常量表比对 |
| RocketMQ 是否禁止客户端 PULL 系统主题 | 未验证；本条按"mq-rust 无保护"描述事实，未断言 Java 侧差异 |
| 重试阶梯公式 `delayLevel = 3 + reconsumeTimes` | 凭 4.9 实现记忆，仓库内无 Java 源码可引；若需精确值建议拉 `apache/rocketmq` 4.9.8 源码复核 |
| POP/SimpleConsumer 在 5.x 的完整能力面 | 未实现，无需对标细节 |

## 附录 B：本次审计用到的关键 grep（可复现）

```text
SCHEDULE_TOPIC                     -> 全仓零命中
POP / SimpleConsumer / LiteTopic   -> 零命中（仅 deploy/docker-compose.lite.yml）
TimerWheel / timer                 -> 零命中
MessageRequestMode / orderly       -> 零命中
QUERY_NOT_FOUND                    -> 零命中（协议常量缺失）
PULL_OFFSET_MOVED                  -> 仅在 mq-protocol/src/lib.rs:386 定义，未被返回
SEARCH_OFFSET_BY_TIMESTAMP         -> 仅在 mq-protocol/src/lib.rs:350 定义，broker/namesrv 未处理
mq_txn:: / TxRecord / TxState      -> broker 只用 HALF_TOPIC/OP_TOPIC 两个常量
```
