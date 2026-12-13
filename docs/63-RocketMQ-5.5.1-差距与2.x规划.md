# RocketMQ 5.5.1 差距分析与 2.x 实施规划

> 目标：以 Apache RocketMQ **rocketmq-all-5.5.1**（tag，2026-08-20 发布）为基准，
> 梳理 mq-rust 当前能力差距，给出可执行的 **2.x** 实施路线，最终实现 5.5.x 功能对齐。
>
> 基准来源：
> - 源码：<https://github.com/apache/rocketmq/tree/rocketmq-all-5.5.1>（下文路径均相对该 tag）
> - 发布说明：<https://github.com/apache/rocketmq/releases/tag/rocketmq-all-5.5.1>
> - 功能文档：`docs/en/Feature.md`、`docs/en/proxy/`、`docs/en/controller/`
> - 当前 mq-rust 状态：[docs/34](34-5x-RPC覆盖矩阵.md)、[docs/57](57-RocketMQ源码对比.md)、
>   [README §3/§9](../README.md)、[docs/36](36-最终验收审计.md)
>
> 状态：**规划（本轮未开始功能实现）**；1.0.0 行为保持不变，直至 2.x 阶段验收。

---

## 1. 5.5.1 仓库模块地图（源码阅读结论）

| 模块 | 关键内容（5.5.1） | mq-rust 对应 |
|---|---|---|
| `proxy/` | 独立 Proxy 进程：`ProxyStartup`、`ProxyMode`、gRPC/Remoting 接入、`processor/{Producer,Consumer,Pop,ReceiptHandle,Transaction,Client}Processor`、`ReceiptHandleProcessor`、`QueueSelector`、`validator/` | **缺失**（当前 broker 内嵌 gRPC，无独立 Proxy） |
| `broker/` | 请求处理器、POP/定时/事务/Lite 逻辑、消费位点、主从与控制器模式 | 部分（`mq-broker/src/server.rs` 等） |
| `store/` | CommitLog/ConsumeQueue、RocksDB CQ、`TimerMessageStore`、索引、冷热分离 | 部分（自研 CommitLog/CQ；无 RocksDB/TimerWheel） |
| `tieredstore/` | `TieredMessageStore`、`MessageStoreConfig`、file/index/metadata/provider、read-ahead cache、memory backpressure | **缺失** |
| `controller/` | DLedger Controller：选主、副本状态、Broker 身份与epoch | 部分（`mq-raft` 自研 Raft，无 DLedger controller 语义） |
| `namesrv/` | 路由、注册/心跳、Controller 交互 | 已有（[docs/20](20-交付索引.md)） |
| `remoting/` | 协议帧、FastCodesHeader、RPC hook、TLS | 已有（`mq-protocol`） |
| `client/` | 4.9.x Remoting 客户端（历史兼容） | `mq-client` 部分 |
| `common/` | 配置、Topic/Subscription、消息属性、ACL 模型 | 部分（`mq-common`） |
| `auth/` | ACL 2.0、认证上下文 | 部分（`mq-broker/src/acl.rs`） |
| `filter/` | Tag/SQL92/类过滤 | 部分（Tag/SQL92） |
| `container/` | 容器化/部署辅助 | 部分（`deploy/`） |
| `tools/` | mqadmin 命令集 | 部分（`mq-broker` admin/gRPC） |
| `example/` | 4.x/5.x 示例 | 无（仅测试工具） |

> 5.5.1 的重点演进（发布说明）：**Tiered Storage 稳定性/背压/读缓存**、
> **Lite Mode（LiteTopic/LMQ）**、**Proxy/gRPC**（POP、收据、长轮询、TLS keepalive）、
> **RocksDB CQ + 原生 CqCompactionFilter**、**Timer 消息 RocksDB 修复**、
> **DLedger Controller**（legacy broker DLedger 模式弃用）。

## 2. 当前 mq-rust 能力对照

| 领域 | 当前能力 | 5.5.1 要求 | 差距级别 |
|---|---|---|---|
| 4.9.8 Remoting | 38/38 Java 客户端矩阵、92 入站命令码 | 兼容保留 | 无（保持） |
| 5.x gRPC Messaging/Admin | Messaging 17 + Admin 16 已实现，4 类客户端冒烟 | 完整 5.x 语义（POP、收据、Lite、事务、Telemetry） | **P0** |
| Proxy 进程 | 无；broker 内嵌 gRPC | 独立 `mq-proxy`（gRPC + Remoting 代理、路由/客户端管理） | **P0** |
| POP 消费 | 无（仅 PULL/Push） | Pop/ack/changeInvisible/revive、顺序 POP、重试/DLQ、收据 | **P0** |
| LiteTopic / LMQ | 无 | LiteTopic 生命周期、LMQ 存储（CombineConsumeQueue）、事件分发、通配订阅 | **P0** |
| TimerWheel 定时消息 | 18 级延时 + `__STARTDELIVERTIME` | 5.x 毫秒级定时（TimerMessageStore/RocksDB）、定时取消 | **P0** |
| Controller/HA | 自研 Raft（3 副本、快照、选主） | DLedger Controller 语义、Broker epoch、副本状态机 | **P1** |
| Tiered Storage | 无 | Provider（POSIX/S3）、tiered CQ/index、读缓存、内存背压 | **P1** |
| RocksDB CQ / compaction | 自研 CQ | RocksDB CQ、原生 CqCompactionFilter | **P1** |
| ACL 2.0 / mTLS | ACL 1.x、Remoting/gRPC TLS | ACL 2.0 topic/group/Admin；`MQ_ACL2_MTLS=1` 证书主体 | **P1** |
| 可观测性 | metrics/raft/admin/trace | 5.x metrics、OTel、Proxy 指标、LMQ 指标 | **P2** |
| 部署/运维 | Docker/kind/PVC | Proxy 独立部署、controller 部署、tiered provider 配置 | **P1** |
| 客户端兼容 | 4.9.8 Java 38 场景、5.2.2 7 场景 | 5.5.x 官方 gRPC 客户端、Proxy 协议 | **P0/P1** |

### 2.1 关键缺口（P0）

1. **Proxy**：5.x 客户端实际连接 Proxy（gRPC 8080/8081、Remoting 8082），
   Proxy 负责路由、客户端管理、POP/Lite/Transaction/ReceiptHandle 逻辑；
   mq-rust 目前把 gRPC 直接放在 broker，缺少 `ProxyMode`（LOCAL/CLUSTER/REMOTE）与
   独立扩缩能力。
2. **POP**：`PopMessageProcessor` 的不可见时间、收据（receipt handle）、
   ack/changeInvisible、revive/retry、顺序 POP、POP 与 PULL 模式切换（`setConsumeMode`）。
3. **Lite Mode**：LiteTopic（多级 topic）、LMQ（Light Message Queue）存储、
   `CombineConsumeQueueStore`、通配订阅、事件分发、LMQ 指标。
4. **TimerWheel**：5.x 定时消息不再依赖 18 级延时；需要 Timer Log + RocksDB CQ、
    deliverTime 精确投递、取消、读写分离。
5. **gRPC 完整语义**：Telemetry/EndTransaction/ForwardToDLQ/ChangeInvisible 等
   （当前 17+16 方法覆盖但语义需逐项对齐 5.5.1）。

## 3. 2.x 目标架构

```text
                5.x gRPC 客户端 / 5.x Remoting 客户端 / 4.9.8 Java 客户端
                        │                    │                    │
                        ▼                    ▼                    ▼
                 mq-proxy（新）  ── Remoting/gRPC 接入、路由、客户端管理
                   │  gRPC :8080/:8081     │ Remoting :8082
                   ▼                       ▼
                 mq-broker（POP/Lite/Timer/Transaction/Store）
                   ├─ mq-store：CommitLog/CQ/RocksDB CQ/索引
                   ├─ mq-timer（新）：TimerWheel/Timer Log/RocksDB CQ
                   ├─ mq-lite（新）：LMQ/CombineConsumeQueue/LiteTopic
                   ├─ mq-tiered（新）：TieredMessageStore + provider（POSIX/S3）
                   └─ mq-raft（现有）+ mq-controller（新）：Controller/HA
                 mq-namesrv（路由/注册/心跳）
```

设计原则：

1. **双协议并存**：4.9.8 Remoting 与 5.x gRPC/Proxy 同时可用；不改动已验收的 4.9.8 语义；
2. **Proxy 可独立部署**：LOCAL（同进程）、CLUSTER（独立进程连 namesrv/broker）、REMOTE；
3. **存储分层**：本地 CommitLog/CQ 为一级，RocksDB CQ/Tiered Storage 为二级；
4. **兼容优先**：消息格式、Topic/Group 语义、消费位点与 4.9.8 保持兼容；
5. **可验证**：每个阶段有官方客户端/协议测试、混沌测试、性能门槛。

## 4. 分阶段实施计划

### Phase 0（准备，1 轮）
- 引入 5.5.1 官方 gRPC 客户端测试夹具（Java 5.5.x / Go 可选），建立 Proxy/协议回归基线；
- 固化 5.5.1 源码关键路径笔记（Proxy processor、POP、LMQ、Timer、Tiered）；
- 定义 2.0 兼容矩阵与性能门槛（见 §6）；
- 产出：`docs/64-proxy-protocol.md`、`tools/java-matrix5-proxy/`。

### Phase 1（Proxy + gRPC 语义，目标 2.0.0-alpha1）
1. 新建 `crates/mq-proxy`：监听 gRPC（8080/8081）与 Remoting（8082），实现 `ProxyMode`；
2. 路由/客户端管理：namesrv 路由缓存、Producer/Consumer 注册、clientId 生命周期；
3. 迁移/复用 `mq-broker` gRPC 服务到 Proxy（broker 保留内部 gRPC 供 LOCAL 模式）；
4. 补齐 gRPC 语义：EndTransaction、ForwardToDLQ、ChangeInvisible、Telemetry、
   长轮询/keepalive/TLS；
5. 测试：官方 5.5.x Java gRPC 客户端全场景、4.9.8 矩阵回归、Proxy 故障切换；
6. 验收：Proxy 独立进程跑通 5.x 收发/POP 基础；性能开销 <10%。

### Phase 2（POP 消费，目标 2.0.0-alpha2）
1. `mq-broker` 新增 POP 存储：不可见时间、收据（handle）、ack/changeInvisible/revive；
2. 顺序 POP、POP 重试与 DLQ、POP 指标；
3. `setConsumeMode`（mqadmin/Proxy）切换 PULL/POP；
4. 测试：POP 并发/重复投递/超时/收据过期、与 4.9.8 消费者隔离；
5. 验收：POP 吞吐 ≥ PULL 的 80%，不丢不重（at-least-once 语义）。

- 2.0.0-beta.1：4.9.8 矩阵 38/38、5.2.2 矩阵 7/7 复测通过；mTLS/controller/CQ
  变更后再次复测仍 38/38、7/7；剩余 GA 阻塞项见
  [docs/65](65-2.0.0-beta.1-发布说明.md)。

### Phase 3（Lite Mode + Timer，目标 2.0.0-beta1）
1. `crates/mq-lite`：LiteTopic 生命周期、LMQ append/read、CombineConsumeQueueStore、
   通配订阅、事件分发、LMQ 指标；
2. `crates/mq-timer`：Timer Log + RocksDB CQ、毫秒级 deliverTime、取消、恢复；
3. Proxy 层接入 LiteTopic 与定时消息；
4. 测试：LiteTopic 大量 topic、订阅/退订、定时精度/取消、重启恢复；
5. 验收：LMQ 单 broker 10 万 topic 压测；定时误差 P99 ≤100ms。

### Phase 4（Controller + Tiered Storage/RocksDB，目标 2.0.0-beta2）
1. `crates/mq-controller`：DLedger Controller 语义（选主、epoch、副本状态、Broker 注册）；
2. `crates/mq-tiered`：`TieredMessageStore`、provider（本地 POSIX、S3 兼容）、
   tiered CQ/index、read-ahead cache、内存背压；
3. RocksDB CQ（可选特性）与 CqCompactionFilter（Rust rocksdb crate）；
4. 部署清单：Proxy/Controller/Tiered 配置与 K8s 资产；
5. 测试：controller 故障切换、tiered 冷读/热读/回源、RocksDB 兼容。

### Phase 5（硬化与 GA，目标 2.0.0）
- 5.5.1 官方客户端全矩阵、Proxy/POP/Lite/Timer/Tiered 端到端；
- 性能回归与容量基准（单机 17k async 保持、Proxy 开销、POP/LMQ/Timer 基准）；
- 文档：2.x 迁移指南、兼容矩阵、运维手册；
- 版本：`Cargo.toml` → `2.0.0`，CHANGELOG/README/docs 同步，tag `v2.0.0`。

### Phase 6（2.1+，后续）
- S3 tiered provider 生产化、OTel、ACL 2.0 完整、mqadmin 命令全覆盖、Dashboard；
- 性能优化：RocksDB 调优、Proxy 零拷贝、POP 批量化。

## 5. 代码落点（计划）

| 新/改 | 路径 | 说明 |
|---|---|---|
| 新 crate | `crates/mq-proxy/` | Proxy 进程/库、gRPC/Remoting 接入、processor |
| 新 crate | `crates/mq-lite/` | LMQ、LiteTopic、CombineConsumeQueue |
| 新 crate | `crates/mq-timer/` | Timer Log/Wheel、RocksDB CQ |
| 新 crate | `crates/mq-tiered/` | TieredMessageStore、provider、cache |
| 新 crate | `crates/mq-controller/` | DLedger Controller 语义 |
| 改 | `crates/mq-broker/src/server.rs` | POP/Lite/Timer 请求分派、消费模式 |
| 改 | `crates/mq-protocol/` | gRPC proto 扩展、Remoting 代理码 |
| 改 | `crates/mq-store/` | RocksDB CQ 适配层 |
| 改 | `deploy/` | Proxy/Controller/Tiered 部署资产 |
| 测试 | `tools/java-matrix5/`、`tests/compat/` | 5.5.x 客户端与 Proxy 场景 |

## 6. 测试、性能与验收门槛

| 维度 | 门槛 |
|---|---|
| 功能 | 5.5.1 官方 gRPC 客户端全场景；4.9.8 矩阵 38/38 不回归；Proxy/POP/Lite/Timer 端到端 |
| 正确性 | POP 不丢不重（at-least-once）；定时误差 P99 ≤100ms；Controller 选主/追平；Tiered 回源一致 |
| 性能 | 单机 async ≥17k TPS 保持；Proxy 转发开销 <10%；POP ≥PULL 80%；LMQ 10 万 topic；Timer P99 ≤100ms |
| 稳定性 | 600s 长跑 failed ≤1%、p99 ≤10s；Proxy/Controller 滚动升级；Tiered 故障降级 |
| 文档 | docs/32 类门槛、2.x 迁移指南、运维手册、README 中英 |
| 版本 | 2.0.0 GA 前保持 `2.0.0-*` 预发布；CHANGELOG/README/docs 一致 |

## 7. 风险与依赖

1. **RocksDB 原生依赖**：需 `rocksdb` crate 与 C++ 工具链；Windows 构建需预编译或特性开关；
2. **S3 provider**：需要对象存储测试环境（MinIO 可本地）；
3. **Proxy 兼容性**：5.x Remoting/Proxy 协议细节需以 5.5.1 源码与官方客户端为准；
4. **工作量**：Proxy/POP/Lite/Timer/Tiered/Controller 均为大模块，按 Phase 分多轮交付；
5. **不破坏 1.0**：2.x 分支保持 4.9.8 行为，所有改动需回归矩阵；
6. **性能目标**：Proxy 引入额外跳转，需压测确认 <10% 开销。

## 8. 版本与文档计划

- `1.0.0` → `2.0.0-alpha1` → `alpha2` → `beta1` → `beta2` → `2.0.0`；
- 每阶段更新：`docs/63` 进度、`docs/64` 协议、`docs/20`、`docs/README`、`README(.en)`、
  `CHANGELOG`、`docs/rounds`；
- 2.0.0 GA 门槛全部通过后改 `Cargo.toml` 主版本并打 tag `v2.0.0`。

## 9. 实现进展（2026-12-12）

- 新建 `crates/mq-proxy`，二进制 `mqproxy`（Phase 1 骨架）：
  - 独立进程监听 5.x gRPC（`--grpc-listen`，默认 `0.0.0.0:8080`）；
  - `--broker-grpc` 上游 broker 端点，**lazy connect**（broker 重启期间代理仍可启动）；
  - `QueryRoute` 本地应答（静态队列 0..N-1，Broker 端点指向上游）；
  - 一元数据面 `SendMessage`、`AckMessage`、`Heartbeat`、`QueryAssignment`、
    `ChangeInvisibleDuration`、`NotifyClientTermination`、`EndTransaction`、
    `ForwardMessageToDeadLetterQueue`、`GetOffset`、`UpdateOffset`、`QueryOffset`、
    `RecallMessage`、`SyncLiteSubscription` 转发到上游；
  - 流式 `ReceiveMessage`、`PullMessage` 已转发；`Telemetry` 双向流已通过有界 mpsc 中继（客户端帧→上游、上游响应流→客户端）；
  - `cargo check/clippy` 通过，新增端点解析单测；工作区测试 **436 passed**。
- POP 基础落地：`mq-protocol` 增加 5.x POP 请求码（POP_MESSAGE 200050、ACK_MESSAGE
  200051、CHANGE_MESSAGE_INVISIBLE_TIME 200053、NOTIFICATION 200054、POLLING_INFO
  200055、BATCH_ACK_MESSAGE 200151）；`mq-broker/src/pop.rs` 统一收据句柄编解码并供
  gRPC/Remoting 复用，含格式校验单测；
- Remoting POP 端到端测试：真实 broker 二进制 + 原始 Remoting 客户端，验证
  `POP_MESSAGE` 批量/`POP_CK`、`ACK_MESSAGE` 推进位点、`CHANGE_MESSAGE_INVISIBLE_TIME`
  延长租约（二次 POP 只返回未租出的第三条）；
- 新增 `crates/mq-timer`（2.x Phase 3 基础）：内存 TimerWheel（按 `tick_ms` 分桶，
  insert/remove/advance/next_deadline，3 个单测）+ `TimerLog`（25 字节定长记录、
  校验和、append/replay/recover_into，尾部半条记录截断，3 个单测）；
- 新增 `crates/mq-lite`（2.x Phase 3 基础）：`%LMQ%` topic 编解码、lite 组元数据、
  带配额的内存订阅注册表（subscribe/unsubscribe/unsubscribe_all），3 个单测；
  LMQ 存储/事件分发、broker 接入与 RocksDB CQ 待下一步；
- `POP_LITE_MESSAGE(200070)`：从组订阅的全部 `%LMQ%<name>` 收集候选，按 store
  timestamp 合并（避免单 lite topic 饥饿）后写租约/`POP_CK`，响应复用 POP 头；
  e2e 覆盖订阅投递与双 lite topic 合并；
- lite 事件分发：`mq-lite` 新增 `LiteEventBus`/`LiteEvent`（mpsc 扇出、接收端
  drop 清理），`LITE_SUBSCRIPTION_CTL` 变更后发布事件并唤醒 `delivery_notify`，
  3 个单测；
- Lite 客户端信息：`GET_LITE_CLIENT_INFO(200077)` 返回 `LITE_SUBSCRIPTION_CTL` 中
  `clientId` 最近一次生效的 `{group, liteTopicSet}` 快照；e2e 覆盖；
- `RECALL_MESSAGE(370)`：解析 v1 撤回句柄（base64 URL：`v1 topic brokerName ts msgId`），
  校验 topic/时间后调用 `cancel_delay` 取消未到期延迟消息；发送结果 `msgId` 对齐
  UNIQ_KEY（5.x SendResult 语义）；e2e 覆盖撤回后不再投递；
- 新增 `crates/mq-auth`（2.x ACL 2.0 基础）：`Resource`/`Action`/`PolicyEntry`/
  `Policy` 与 `evaluate`（显式 Deny 优先、默认 Deny、topic/group 通配与 Any），
  3 个单测；认证 provider 与 broker 接入待下一步；
- `mq-auth` 新增 `Acl2Policy`：JSON 策略文件加载（subject/entries/topic/group/
  cluster/any、Publish/Subscribe/Admin、Allow/Deny），未知 subject 默认 Deny，
  3 个单测；broker 接入待下一步；
- ACL 2.0 接入：`MQ_ACL2_FILE` 加载策略；在 ACL 1.x 签名校验通过后，对
  SEND/PULL/POP/ACK 等按 topic 评估 Publish/Subscribe，拒绝返回 `NO_PERMISSION`；
  新增 `acl2_enforcement` e2e（允许 topic 成功、其他 topic 拒绝）；
- Lite 信息面：`GET_BROKER_LITE_INFO(200074)` 返回全部 lite 组及订阅，
  `GET_LITE_TOPIC_INFO(200076)` 反查某 lite topic 的订阅组；e2e 覆盖；
- Tiered 管理面：`POST /tiered/offload` 把 `commitlog-*` 段快照复制到
  `MQ_TIERED_ROOT`（默认 `<store>/tiered`），幂等跳过已下沉段；
  `GET /tiered/stat` 返回段数/字节数，`GET /tiered/list` 列出段，
  `POST /tiered/restore` 把段恢复到本地 commitlog；`GET /tiered/messages` 用
  `mq-store::decode_segment` 解码段内消息（冷读校验）；e2e 覆盖
  offload/list/messages/restore；消息级自动回源/本地淘汰仍待实现；
- Controller 服务门面：`mq-controller::ControllerService` 提供传输无关的
  register/offline/elect/leader JSON 处理（epoch 冲突 416、离线副本不可当选），
  3 个单测；HTTP/Remoting 传输与 broker 接入待下一步；
- Controller HTTP 参考传输：`mq_controller::serve` 在 TcpListener 上处理
  线程/连接、Content-Length 与 JSON 响应；e2e 覆盖 register→elect→leader
  与重复 epoch 的 416；DLedger Raft 协议与 broker 接入仍待实现；
- Tiered 冷读回源：`BrokerStore` 读 CQ 时本地 commitlog 读取失败则按 shard/物理
  位点从 `commitlog-<shard>-<base>` 分层段取回消息（`decode_segment`）；
  集成测试删除本地段并重开 store 后仍能 PULL；本地淘汰策略仍待实现；
- Tiered 本地淘汰：`POST /tiered/evict` 在 `MQ_TIERED_ALLOW_EVICT=1` 下删除
  已有相同分层副本的**已关闭**段（每 shard 保留最新段，校验字节数）；
  e2e 覆盖小段轮转后淘汰；冷读回源可继续读取被淘汰段；
  `MQ_TIERED_AUTO_OFFLOAD_MS` 可启用后台周期下沉；`MQ_TIERED_AUTO_EVICT_MS` +
  `MQ_TIERED_ALLOW_EVICT=1` 可启用后台淘汰，`MQ_TIERED_EVICT_MIN_AGE_MS` 保护新段；
- `SWITCH_TIMER_ENGINE(5001)`：接受 `E_T=F`（文件时间轮，当前实现），
  `E_T=R`（RocksDB timeline）因无 store 返回失败；`GET_TIMER_METRICS` 暴露 engine；
  e2e 覆盖；
- ACL 2.0 组级授权：subject 含 Group/Any 规则时，Subscribe 请求同时校验
  topic 与 `consumerGroup`（`Acl2Policy::has_group_rules`）；e2e 覆盖
  allowed/blocked group；
- Raft 日志持久化：persistent_with_raft 保存/恢复 term/voted_for/log/commit；
  测试覆盖重启恢复；
- 后台 tick 线程：spawn_tick 周期驱动竞选/复制，单节点自动当选测试；
- 选举/心跳 tick：tick 超时竞选、leader 复制；需外部周期调用，后台线程待接入；
- Leader 复制步骤：replicate 推送日志、多数派 commit、下发 leader_commit；
  选举超时/周期心跳循环仍待实现；
- Raft peer 客户端：HTTP RequestVote/AppendEntries + campaign 多数票竞选，
  2 个集成测试；仍缺超时定时器/heartbeat 循环；
- Raft 选举状态机：start_election/become_leader 与多数票判定；定时器与 peer 客户端待实现；
- Controller Raft 路由：/raft/vote、/raft/append、/raft/status 已暴露，3 节点服务
  测试覆盖复制/commit/投票；leader 选举定时器与 peer 客户端仍待实现；
- Controller Raft 原语：term、voted_for、日志匹配/冲突截断、多数派 commit；
  缺网络传输/peer RPC，仍待接入；
- Controller 状态持久化：`ControllerService::persistent` 保存 replicas/leader/epoch，
  重启可恢复；仍无 Raft 日志复制；
- Controller 存活：`/heartbeat`、`/expire`（TTL 离线 + 清空失联 leader）、
  broker `MQ_CONTROLLER_HEARTBEAT_MS` 与 admin 转发；仍无 Raft 复制；
- Controller 接入：设置 `MQ_CONTROLLER_HTTP` 后，broker admin 的
  `/controller/register|elect|status|view` 转发到外部 `mq-controller` HTTP
  服务（cluster 由 `MQ_CONTROLLER_CLUSTER` 指定）；e2e 覆盖；
- mTLS 认证：`MQ_ACL2_MTLS=1` 以客户端证书 SHA-256 指纹作为 ACL2 主体，需 ACL 1.x 账户文件；
  e2e 覆盖 Publish 允许、Admin 默认拒绝；
- ACL 2.0 Admin 动作：subject 含 Cluster/Any 的 Admin 规则时，非发布/订阅请求
  按 Admin 评估并拒绝（`has_admin_rules`）；e2e 覆盖签名管理请求被拒；
- CQ 压缩基础：`ConsumeQueue::truncate_to` 删除后续段并缩短末段，
  `BrokerStore::truncate_cq` + `POST /cq/truncate?topic=&queue=&entries=` 暴露；
  mq-store/mq-broker 各 1 个测试；RocksDB CQ/CqCompactionFilter 仍待实现；
- CQ 自动压缩基础：`BrokerStore::compact_cq_tail/compact_all_cqs` 删除 commitlog
  位点越界的 CQ 尾部；`POST /cq/compact?topic=&queue=` 暴露；集成测试注入
  悬空条目后压缩并验证读取；`MQ_CQ_COMPACT_MS` 可启用后台周期压缩；RocksDB CQ 仍待实现；
- Timer 管理面：`GET_TIMER_CHECK_POINT(60)` 返回 56 字节 TimerCheckpoint 布局，
  `GET_TIMER_METRICS(61)` 返回 JSON 计数；延迟投递循环每 200ms 更新
  checkpoint/投递总数；e2e 覆盖到期前不可见、到期后投递、metrics 递增；
- `mq-tiered` 新增 `TieredManager`：`offload(local segment)→provider+index`、按位点
  跨段读取、索引快照保存/重载，3 个单测；broker 下沉时机与本地 CommitLog 一致性
  待接入；
- LMQ 存取：`%LMQ%<name>` 写入复用现有 store，`LITE_PULL_MESSAGE(361)` 与
  `PULL_MESSAGE` 共用头部/读取路径，e2e 覆盖写入后按 LMQ topic 读取；
- `ACK_LITE_MESSAGE(200072)`：按 `liteTopic` 映射 `%LMQ%<name>` 队列，校验
  `extraInfo` 后释放租约并推进位点；e2e 覆盖 ack 后不再重投；
- LiteTopic 管理面：`LITE_SUBSCRIPTION_CTL(200071)` 支持 PARTIAL/COMPLETE
  ADD/REMOVE 并接入 `mq-lite` 注册表（配额 `MQ_LITE_MAX_SUBSCRIPTIONS`），
  `GET_LITE_GROUP_INFO(200078)` 返回组订阅；e2e 覆盖增删/清空；
- `mq-lite` 新增 CombineConsumeQueue（内存模型）：多 lite topic 合并为单一有序位点，
  read 保留 lite topic/自身 offset，ack 推进 base 并拒绝旧读取，3 个单测；
- 新增 `crates/mq-tiered`（2.x Phase 4 基础）：`TieredStore` provider 抽象 +
  `PosixTieredStore`（临时文件+rename 原子写、路径穿越校验、幂等删除），3 个单测；
  broker 下沉策略/索引/读缓存待下一步；
- 新增 `crates/mq-controller`（2.x Phase 4 基础）：`ControllerState` 维护副本/在线
  状态/单调 epoch，`elect` 只接受更高 epoch 且在线副本，3 个单测；Raft/网络与
  broker 注册协议待下一步；
- `mq-tiered` 新增段索引 `TieredIndex`：有序不重叠 `[start,end)`、`lookup(offset)`
  二分定位、拒绝空/重叠区间、JSON 原子保存/加载（3 个单测）；broker 接入待下一步；
- `BATCH_ACK_MESSAGE(200151)`：解析 `{brokerName,acks:[{consumerGroup,topic,queueId,
  startOffset,bitSet.words}]}`，按位图批量释放租约并推进位点；e2e 覆盖一次确认 3 个；
- Remoting POP 基础处理器：`POP_MESSAGE(200050)` 按消费位点取消息、写租约并在消息
  properties 注入 `POP_CK` extraInfo；`ACK_MESSAGE(200051)` 释放租约并推进位点；
  `CHANGE_MESSAGE_INVISIBLE_TIME(200053)` 延长租约；extraInfo 采用 5.5.1
  `ExtraInfoUtil` 的空格分隔格式并有 roundtrip 单测；POP 支持一次长轮询
  （`pollTime`，上限 `long_poll_max_ms`），并在每次 POP 前回收过期租约；
  `order=true` 时队头不可见即停止（顺序 POP），`ACK_MESSAGE` 支持 `attemptId`
  校验（不匹配时保留租约）；租约过期按重投计数重新可见，达到
  `MQ_POP_MAX_ATTEMPTS`（默认 16）后移入 `%DLQ%<group>` 并推进位点；
  POP e2e 覆盖重试两次后进入 DLQ；后台 reviver 按
  `MQ_POP_REVIVE_INTERVAL_MS`（默认 1000）独立回收，不依赖 POP 请求；
- `setConsumeMode` 基础：`SET_MESSAGE_REQUEST_MODE(416)` 设置 (topic, group) 的
  PULL/POP 模式并拒绝 `%RETRY%` topic，`GET_ALL_MESSAGE_REQUEST_MODE(416)` 读回；
  模式持久化到 `<store>/broker-kv.json`（namespace `consumeMode`）并在启动时恢复；
  e2e 覆盖设置/读回/重试 topic 拒绝/broker 重启后仍生效；
- 新增 `PopLeaseManager`（内存租约表）：reserve/is_invisible/change_invisible/ack/
  revive_expired/len，覆盖不可见时间、确认与过期回收；单测验证生命周期；
  已接入 Remoting POP 处理器（每次 POP 前清理过期租约）；
- 新增 Proxy 全链路 e2e：真实 broker gRPC + `mqproxy` + 生成客户端，覆盖
  QueryRoute→SendMessage→ReceiveMessage（不可见租约+收据）→AckMessage；并断言
  重复 ack 不成功、ack 后不重投（POP 语义正确性）；
- 新增 Proxy 端到端测试 `crates/mq-proxy/tests/proxy_smoke.rs`：启动 `mqproxy` 二进制，
  通过 gRPC 调用 QueryRoute 断言队列数/broker 端点（上游关闭端口，验证 lazy connect）；
- 版本保持 `1.0.0`；Proxy 尚未接入 POP/Lite/Timer/Controller/Tiered。
- 下一步：5.5.x 客户端夹具联调 Proxy（QueryRoute+SendMessage 闭环），
  再实现 `ReceiveMessage`/`Telemetry` 流式转发与 POP。

## 10. 本轮结论与下一步

- 已完成 5.5.1 源码/发布说明的模块级差距分析（§1–§2）与 2.x 分阶段计划（§3–§8）；
- **未改动任何运行时行为，版本保持 1.0.0**；
- 下一步（Phase 0/1）：搭建 5.5.x 客户端夹具与 `mq-proxy` 骨架，
  实现 Proxy gRPC 收发最小闭环，再逐步补齐 POP/Lite/Timer/Tiered/Controller。
