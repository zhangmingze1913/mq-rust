# MQ-rust 与 RocketMQ 目标能力差距评估

> 评估对象：`H:\mq\mq-rust`（当前 HEAD 对应 R273，README 声称 4.9.8 Remoting 兼容）。  
> 基准：`docs/research/rocketmq-architecture-notes.md` 的 9 项能力。  
> 结论：**未达到完整 RocketMQ 架构/5.x 能力**；达到的是“RocketMQ 4.9.8 Remoting + Java SDK 的部分兼容 + 自研 Raft/TC”，不能宣称 5.x Proxy/gRPC 数据面、IndexFile、mmap、DLedger/Controller 兼容。

---

## 1. 总览评分

| # | 能力 | 状态 | 结论 |
|---|---|---|---|
| 1 | 逻辑架构（NS/Broker/Producer/Consumer/Proxy） | 🟡 部分 | 前四者具备；**无 5.x Proxy**，gRPC 仅 Admin |
| 2 | 存储（CommitLog/CQ/IndexFile/mmap/刷盘/检索/DLedger） | 🟡 部分 | CommitLog/CQ 有；**无 IndexFile、无 mmap、无同步刷盘语义、无 DLedger/Controller** |
| 3 | 消息类型（普通/顺序/事务/延时/批量/DLQ/重试/Tag/SQL92/轨迹） | 🟡 部分 | 多数具备；**5.x TimerWheel 无**；轨迹为本地 JSONL，不是 RocketMQ Trace Topic |
| 4 | 事务完整链路（Half/Op/check-back/状态表） | 🟡 部分 | 有 Half WAL + TC + check-back；**无 RMQ_SYS_TRANS_HALF_TOPIC / OP_HALF_TOPIC 架构**，内部实现不同 |
| 5 | 消费语义（集群/广播/Push/Pull/offset/至少一次/重试/DLQ） | 🟡 部分 | Push/Pull、集群、offset、重试/DLQ 有；**广播模式未发现实现**；无 POP/SimpleConsumer |
| 6 | 性能（官方 benchmark/公开压测） | 🔴 未达 | 2C8G/4C10G 全链路约 1.1k/1.45k msg/s；远低于 RocketMQ 公开量级；且环境/场景不同 |
| 7 | 协议与 SDK（Remoting/gRPC/Proxy/Java/4.x-5.x 兼容） | 🟡 部分 | Remoting 4.9.8 + Java 4.9.8/5.3.4 Remoting 通过；**无 gRPC 数据面/Proxy**；gRPC SDK 不可用 |
| 8 | 运维与高可用（切换/脑裂/堆积/冷读/清理/PageCache） | 🟡 部分 | 有 Raft/quorum/fence/retention/CQ 冷读；**无 Controller/DLedger 兼容、无 mmap PageCache 路径** |
| 9 | 不足/可改进点 | ✅ 已识别 | 见研究笔记第 9 节；本项目自身差距见下文 |

图例：✅ 达成；🟡 部分；🔴 未达/缺失。

---

## 2. 逐项差距与证据

### 2.1 逻辑架构

| 要求 | 现状 | 证据 | 差距 |
|---|---|---|---|
| NameServer 无状态路由 | 有 `mq-namesrv`，Broker 注册/路由 | `crates/mq-namesrv`、`docs/02-RocketMQ架构分析.md` | 无集群间路由同步（NameServer 本就不通信），但缺 5.x Controller 嵌入 |
| Broker 存储/投递 | 有 `mq-broker` | `crates/mq-broker` | 与 5.x Proxy 分离架构不同 |
| Producer/Consumer | Java SDK 可连 | `tests/compat`、R01–R273 | 仅 Remoting |
| Proxy（5.x） | **缺失** | `crates/mq-broker/src/grpc.rs` 仅 Health/Stats/TxStatus；无 `mq-proxy` crate | 无 gRPC 数据面、无协议适配、无无状态接入层 |

**结论**：4.x 四组件形态基本具备；5.x 逻辑架构未达到。

### 2.2 存储

| 要求 | 现状 | 证据 | 差距 |
|---|---|---|---|
| CommitLog 顺序写、分段 | 有，默认 256MB 分段（RocketMQ 默认 1GB） | `mq-store/src/lib.rs` `DEFAULT_COMMITLOG_SEGMENT_BYTES=256MB`、`--commitlog-segment-bytes` | 默认段大小不同；无 1GB 固定文件语义 |
| ConsumeQueue 20B/30 万条 | 有 20B 条目、可配置段条目（默认 10 万） | `CQ_ENTRY_LEN=20`、`--cq-segment-entries` | 默认段条目 10 万，不是 RocketMQ 30 万 |
| IndexFile（key/time 检索） | **缺失** | 全仓库无 `IndexFile`；仅有 `msg_index` 内存/HashMap + `index` 日志（msgId→queue offset） | 无按 Key/时间查询、无 400MB 哈希索引文件 |
| mmap / MappedByteBuffer | **缺失** | `mq-store/src/lib.rs` 注释明确“would use memmap2”；代码用 `File`/`seek`/`write_all` | 无 mmap、无 PageCache 映射、无定长映射文件 |
| 同步/异步刷盘 | 只有后台周期 `sync()`（`--flush-interval-ms`），无“同步刷盘 ACK” | `main.rs` flush loop；`CommitLog::sync` | 无法提供 RocketMQ 同步刷盘语义；崩溃可能丢数据 |
| ReputMessageService 异步构建 CQ/Index | CQ 在 append/apply 路径同步构建；无独立 reput 线程 | `store.rs` `append_cq`/`append_cq_batch` | 写路径耦合，缺异步分发/可见性延迟模型 |
| 按 msgId 检索 | 有内存 msg_index + 日志 | `msg_index`、`find_by_msg_id` | 有，但不是 RocketMQ 16B MessageId + `VIEW_MESSAGE_BY_ID` 的完整语义 |
| 按 Key 检索 | 部分：properties 里 KEYS 可能用于过滤，但无 IndexFile | `filter.rs`、`msg_index` | 无 Key 查询 |
| DLedger/Controller | **不兼容**：broker 用 openraft 复制消息；TC 是自研 openraft | `mq-raft`、`mq-tc`；`docs/25-Raft日志复制设计.md` | 无 DLedger CommitLog、无 Controller/SyncStateSet/EpochFile；不能与 RocketMQ 集群混部 |

**结论**：存储“形似”（CommitLog+CQ）但关键检索/映射/刷盘/HA 不同；不能宣称 RocketMQ 存储兼容。

### 2.3 消息类型

| 能力 | 现状 | 证据 | 差距 |
|---|---|---|---|
| 普通/同步/异步/oneway | 通过 | R01/R173 | — |
| 顺序消息 | 通过 50 条有序 | R06/R23 | 无 MessageGroup/5.x FIFO API，但 4.x 队列顺序可用 |
| 事务消息 | commit/rollback/check-back/超时 | R03/R102/R103/R190/R191 | 内部实现不同；见 2.4 |
| 延时 18 级 | 有 `delay_level_ms` 表 | `server.rs:1606` + 单测 | 4.x 兼容 |
| 任意投递时间 | 有 `__STARTDELIVERTIME` | README、R05/R25 | 不是 5.x TimerWheel/TimerLog；精度/持久化模型不同 |
| 批量 | 有 SEND_BATCH | R02/R151 | — |
| DLQ | 有 `%DLQ%` | `server.rs` 546–567、1542 | — |
| 重试 | 有 `%RETRY%`、阶梯/最大次数 | `server.rs`、store | 细节需对照 5.x 元数据 |
| Tag 过滤 | 有 | R02/R25 | — |
| SQL92 | 有 `filter.rs` 最小实现 | `filter.rs` | 只覆盖子集；无完整 SQL92/BloomFilter |
| 消息轨迹 | 本地 TraceLog/JSONL + `/traces` | `trace.rs`、R78/R79 | 不是 RocketMQ `RMQ_SYS_TRACE_TOPIC`，无全链路 Trace 协议 |
| 5.x POP/SimpleConsumer/LiteTopic | **缺失** | 无对应实现 | 5.x 能力未覆盖 |

### 2.4 事务消息

| 要求 | 现状 | 差距 |
|---|---|---|
| Half 消息不可见 | 有 `prepare_half` + half WAL | 不是把 Topic 替换为 `RMQ_SYS_TRANS_HALF_TOPIC` |
| Op Queue | **无 Op Topic/Op 消息** | 用 TC 状态机/审计替代；无 `RMQ_SYS_TRANS_OP_HALF_TOPIC` |
| Commit/Rollback | 有 `commit_half`/`rollback_half` | 行为兼容 Java SDK，但内部存储/恢复模型不同 |
| check-back | 有 `due_half`、backoff、max | 参数/扫描策略自研，不是 `TransactionalMessageCheckService` |
| 状态表/checkpoint | 有 TxRecord/TxState/TC | 不是 RocketMQ 事务状态表/Op 对比 |
| 关键类 | 无同名类；`mq-txn` 是 TxState/TxRecord | 无 `TransactionalMessageService/Bridge/Util` |

**结论**：对 Java SDK 的“行为兼容”有一定验证；对 RocketMQ 内部事务架构**不兼容**，不能用于混部/替换 Broker 的事务存储。

### 2.5 消费语义

| 要求 | 现状 | 差距 |
|---|---|---|
| 集群消费 | 有 | — |
| 广播消费 | **未发现实现**（grep 无 BROADCAST/MessageModel） | 缺失 |
| Push | 有（长轮询） | — |
| Pull | 有 `PULL_MESSAGE` | — |
| Offset | 服务端持久化 | 集群语义有；广播 offset 缺失 |
| 至少一次 | 是 | — |
| 幂等 | 业务责任；有 Inbox API 但非自动 | 无自动去重表 |
| 重试/DLQ | 有 | 需对齐 5.x 重试元数据/不可见时间 |

### 2.6 性能

| 指标 | 本项目（Kiri） | RocketMQ 参考 |
|---|---|---|
| 2C8G 全链路 300s | 333,312 发送，1,152 失败，p99 20.75s | 无同条件官方数据 |
| 4C10G 全链路 300s | 435,968 发送，7,424 失败，p99 7.87s | 无同条件官方数据 |
| 60s | 58k（2C）/124k（4C） | 公开数据常带 batch/刷盘/副本条件 |
| 历史单机批量 | 37k 峰值（非 Raft） | 不可直接对比 |

差距原因：
- 单机 3 broker + 测试 JVM 共享 CPU；
- Raft 同步复制 + 应用层等待；
- 无 mmap、无同步刷盘/组提交硬件优化；
- CQ/索引同步构建；
- 未做多机/多 leader。

### 2.7 协议与 SDK

| 要求 | 现状 | 差距 |
|---|---|---|
| Remoting JSON header + body | 有 | 基本兼容 4.9.8 |
| 4.x Java SDK | 4.9.8 通过 | — |
| 5.x Remoting SDK | 5.3.4 15/15（README） | 仅 Remoting 子集 |
| gRPC/Proxy | **仅 Admin gRPC** | 无 Producer/Consumer gRPC、无 Proxy、无 rocketmq-apis 数据面 |
| 4.x/5.x 客户端兼容 | 4.x Remoting 可连；5.x gRPC 不可用 | 与官方兼容矩阵不符 |

### 2.8 运维与 HA

| 要求 | 现状 | 差距 |
|---|---|---|
| 主从同步/异步 | 有 `--sync-replicate` + quorum + ack | 非 RocketMQ HA 协议 |
| 自动切换 | openraft/quorum + promote + fence | 无 Controller/SyncStateSet/EpochFile |
| 脑裂防护 | Raft quorum/fence/read_only | 传统主从场景仍依赖配置；无 Controller 仲裁 |
| 堆积/冷读 | CQ 冷读、retention | 无 mmap PageCache 管理 |
| 过期清理 | 条数/字节/TTL + 段删除 | 非按时间统一清理；无 IndexFile 清理 |
| PageCache 压力 | 无 mmap，依赖 OS 普通 IO | 无显式页缓存/脏页策略 |

---

## 3. 结论

1. **当前项目不是 RocketMQ 的完整实现**，而是“4.9.8 Remoting 协议兼容 + 自研 Raft/TC + 部分高级特性”的 Rust 消息中间件。
2. 4.x 的普通/顺序/事务/延时/批量/DLQ/重试/Tag/SQL92/轨迹的**行为层**大多覆盖；但事务内部架构、存储索引、刷盘、HA 与 RocketMQ 不同。
3. **5.x 关键能力缺失**：Proxy、gRPC 数据面、TimerWheel、Controller/DLedger、POP/SimpleConsumer、LiteTopic。
4. 性能与 RocketMQ 不在同一量级/测试条件；当前全链路约 1.1–1.45k msg/s，不能用于宣称 RocketMQ 性能对标。
5. 因此“达到上述要求”应回答：**未达到完整要求**；若目标只是 4.9.8 Remoting 子集，则部分达到，但需明确声明非兼容实现。

---

## 4. 建议的优先级

| 优先级 | 项 | 理由 |
|---|---|---|
| P0 | 明确兼容边界：4.9.8 Remoting 子集，不宣称 5.x | 避免错误预期 |
| P0 | IndexFile + Key/Time 查询 | 存储检索是 RocketMQ 核心差异 |
| P0 | mmap + 同步/异步刷盘 + 崩溃恢复 | 性能/可靠性基础 |
| P1 | 5.x Proxy + gRPC 数据面（或明确 out-of-scope） | 5.x 客户端兼容的前提 |
| P1 | 事务 Half/Op Topic 对齐 | 内部架构/混部/迁移 |
| P1 | 广播消费 + 5.x 消费语义 | 消费完整性 |
| P2 | DLedger/Controller 兼容 | 与 RocketMQ 集群互操作 |
| P2 | Trace Topic/协议、SQL92 完整语法 | 生态兼容 |
| P3 | 多机性能、POP、LiteTopic | 规模化/新场景 |

详细执行计划见 `docs/research/rocketmq-alignment-plan.md`。
