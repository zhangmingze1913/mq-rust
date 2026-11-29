# Apache RocketMQ 事实型研究笔记（4.9.x / 5.x）

> 目的：为 MQ-rust 的重写/对标提供可核验的 RocketMQ 事实基线。  
> 资料范围：rocketmq.apache.org 官方文档、apache/rocketmq GitHub 的 `docs/en|cn` 设计与源码路径。  
> 说明：标注“源码/实现”的内容来自 GitHub 源码路径；官方文档未给出统一 benchmark 表，性能章节会明确区分“官方声明”“公开数据”和“本项目实测”。

---

## 1. 逻辑架构与组件交互

### 1.1 四组件（4.x 基线）

| 组件 | 职责 | 关键事实 |
|---|---|---|
| NameServer | 轻量路由注册与发现 | 无状态、彼此不通信；Broker 启动注册并每 30s 上报；Producer/Consumer 每 30s 拉取路由 |
| Broker | 存储、投递、长轮询、HA | CommitLog 顺序写；ConsumeQueue/IndexFile 异步构建；主从复制 |
| Producer | 发送、路由选择、重试 | 客户端缓存 TopicPublishInfo；按队列选择；故障退避 |
| Consumer | 拉取/消费、负载均衡、位点 | Push 本质是 Pull 封装；Rebalance 在客户端完成，默认 20s 周期 |

官方设计文档给出的交互链：

```text
Broker --30s 注册/上报--> NameServer
Producer --30s 拉取/缺路由时拉取--> NameServer
Producer --按队列发送--> Broker --顺序写 CommitLog--> 磁盘
Consumer --Rebalance 后 Pull/长轮询--> Broker
```

来源：[RocketMQ 设计文档（中文）](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)、[消息存储设计（英文）](https://raw.githubusercontent.com/apache/rocketmq/master/docs/en/Design_Store.md)。

### 1.2 5.x 的变化：Proxy

5.0 将 Broker 的“计算/接入”职责拆出，新增**无状态 Proxy**：

- **Local 模式**：Broker 与 Proxy 同进程部署，适合平滑升级；
- **Cluster 模式**：Broker 与 Proxy 分开部署，Proxy 可独立扩缩容；
- Proxy 负责客户端协议适配、权限、消费管理等接入逻辑，Broker 专注存储；
- 5.x 新客户端以 gRPC 为主，旧 Remoting SDK 仍兼容 4.x/5.x 服务端。

来源：[5.0 速览](https://rocketmq.apache.org/zh/version/)、[部署方式（5.0）](https://rocketmq.apache.org/zh/docs/deploymentOperations/01deploy/)、[客户端 SDK 概览](https://rocketmq.apache.org/zh/docs/sdk/01overview/)。

> 注意：5.x 不是“去掉 NameServer”。NameServer 仍负责路由；Proxy 是无状态接入层，不等于路由中心。

---

## 2. 存储：CommitLog、ConsumeQueue、IndexFile、刷盘与检索

### 2.1 文件结构

**CommitLog**

- 所有 Topic 共用、顺序追加的物理日志；
- 单文件默认 **1GB**，文件名 20 位左补零，文件名即该文件起始物理偏移；
- 消息体与元数据都写入 CommitLog；写满滚动到下一个文件；
- 逻辑队列/索引由后台 `ReputMessageService` 从 CommitLog 异步构建。

**ConsumeQueue**

- 每个 Topic 的每个 queue 一个逻辑队列；
- 路径 `store/consumequeue/{topic}/{queueId}/{fileName}`；
- 每条 **20 字节**：8B CommitLog 物理偏移 + 4B 消息长度 + 8B Tag hash；
- 单文件 **30 万条**，约 **5.72MB**；可像数组一样随机访问；
- Consumer 先读 CQ 得到 CommitLog offset/size，再随机读 CommitLog。

**IndexFile**

- 路径 `store/index/{fileName}`，文件名是创建时间戳；
- 文件大小固定为 `40 + 500W*4 + 2000W*20 = 420,000,040` 字节（约 400MB）；
- 40B Header + 500 万 Slot（每槽 4B，存链表头）+ 2000 万 Index（每条 20B：key hash、CommitLog offset、时间戳、next index offset）；
- 本质是“文件中的 HashMap”，支持按 Key 或时间区间查消息；
- 写入 key：优先 `topic + "#" + UNIQ_KEY`，否则对 `KEYS` 属性中的每个 key 建索引。

来源：[Design_Store.md](https://raw.githubusercontent.com/apache/rocketmq/master/docs/en/Design_Store.md)、[design.md（中文，含 IndexFile 精确大小）](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)。

### 2.2 写入路径

```text
Producer SEND
  -> Broker 校验/事务/延迟等预处理
  -> 追加 CommitLog（顺序写）
  -> 同步刷盘：落盘后 ACK
  -> 异步刷盘：写 PageCache 后 ACK，后台刷盘
  -> ReputMessageService 异步分发
       -> 构建 ConsumeQueue（20B 条目）
       -> 构建 IndexFile（key/time）
```

### 2.3 PageCache 与 mmap

- RocketMQ 通过 `MappedByteBuffer`（NIO FileChannel.map）把文件映射到用户态，减少内核/用户态拷贝；
- CommitLog/CQ/IndexFile 都是定长文件，便于整文件映射；
- CQ 顺序读，PageCache 预读后接近内存读；
- CommitLog 消费是随机读，PageCache 未命中时性能受磁盘/IO 调度影响；官方建议 SSD 下使用 Deadline 调度。

### 2.4 刷盘

| 模式 | ACK 时机 | 可靠性 | 性能 |
|---|---|---|---|
| 同步刷盘 | 消息真正落盘后 | 高，适合金融 | 明显较低 |
| 异步刷盘 | 写入 PageCache 后 | 宕机可能丢少量 | 高 |

来源同上。注意：RocketMQ 的“同步刷盘”是 Broker 级配置，不是每条消息单独 fsync；实际由刷盘服务/组提交决定。

### 2.5 消息检索

1. **按 MessageId**：MessageId 16B，含 Broker 地址（IP+端口）与 CommitLog offset；客户端解析后发 `VIEW_MESSAGE_BY_ID`，Broker 用 offset+size 读 CommitLog。
2. **按 Key**：Consumer/Admin 发查询，Broker 在 IndexFile 中按 key hash 找 slot，再遍历 20B index 链表，拿 CommitLog offset 读取消息。
3. **按时间**：利用 IndexFile 的时间戳字段过滤。

### 2.6 DLedger / Controller 与主从复制

**普通主从（4.x 传统）**

- Master/Slave 通过 HA 连接复制 CommitLog；
- 异步复制：延迟低，Master 宕机可能丢少量；
- 同步双写：主备都写成功才 ACK，官方说明性能约低 10%，旧模式 Master 宕机后**不能自动切换**；
- 多 Master 无 Slave：性能最高，但单机宕机期间该机消息不可订阅。

**DLedger 模式**

- 用 DLedger（Raft）实现的 CommitLog 替换原生 CommitLog；
- 副本数必须 3+，ACK 遵循多数派；
- 优点是自动选主/复制；缺点是必须改变存储格式，无法复用原生 HA 存储能力。

**Controller 模式（5.x 自动主备切换）**

- 新增 Controller（DLedger Raft 实现），可独立部署或嵌入 NameServer；
- Controller 维护 Broker 副本组的 **SyncStateSet**，在 Master 掉线/隔离时选新 Master；
- Broker 端 `AutoSwitchHAService` + `ReplicasManager` 负责角色切换、日志截断与复制；
- 引入 `MasterEpoch`、`StartOffset`、`EpochFile`，握手时按 epoch 找截断点；
- 支持 `allAckInSyncStateSet`（全部 SyncStateSet 副本确认才 ACK）、`asyncLearner`（异步 learner，不进 SyncStateSet）、`minInSyncReplicas` 等；
- DLedger 模式与 Controller 模式数据格式不同，官方明确**不支持带数据原地升级**。

来源：[主备自动切换部署](https://rocketmq.apache.org/docs/deploymentOperations/03autofailover/)、[Controller 设计](https://raw.githubusercontent.com/apache/rocketmq/develop/docs/en/controller/design.md)、[部署方式](https://rocketmq.apache.org/zh/docs/deploymentOperations/01deploy/)。

---

## 3. 消息类型与能力

| 能力 | 4.x | 5.x |
|---|---|---|
| 普通消息 | 支持 | 支持 |
| 顺序消息 | 队列级 FIFO | 队列级 FIFO，MessageGroup |
| 事务消息 | Half + Op + check-back | 同类语义，API 改为 gRPC 事务接口 |
| 定时/延时 | **18 个固定等级**：1s/5s/10s/30s/1m/2m/…/2h | 任意时间戳，毫秒参数、默认 1000ms 精度、最长 24h；TimerWheel/TimerLog |
| 批量 | 支持 | 支持 |
| 死信 DLQ | `%DLQ%{group}` | 支持，元数据控制最大重试 |
| 重试 | `%RETRY%{group}`，阶梯间隔 | Push 阶梯/顺序固定；SimpleConsumer 用不可见时间 |
| Tag 过滤 | 精确/`||`/`*` | 支持 |
| SQL92 过滤 | 支持（Broker 端） | 支持（属性过滤） |
| 消息轨迹 | 内置 Trace Topic | 内置 trace + 可观测体系 |

### 3.1 延时消息细节

4.x 18 级（官方表）：

```text
1s, 5s, 10s, 30s, 1m, 2m, 3m, 4m, 5m, 6m, 7m, 8m, 9m, 10m, 20m, 30m, 1h, 2h
```

5.x：

- 设置的是**目标投递 Unix 时间戳（毫秒）**，不是“延时长度”；
- 时间戳必须在当前时间之后且不超过 24h，否则立即投递；
- 定时消息单独存储，到点后重新写入普通存储，再对消费者可见；
- 默认精度 1000ms（秒级），实现上使用 TimerWheel/TimerLog/TimerMessageStore；
- 同一时刻大量定时消息会造成分发压力，官方明确提示。

来源：[4.x 延迟消息](https://rocketmq.apache.org/docs/4.x/producer/04message3/)、[5.x 定时/延时消息](https://rocketmq.apache.org/zh/docs/featureBehavior/02delaymessage/)。

### 3.2 过滤

- Tag：单 Tag 精确、`TagA||TagB` 或、`*` 全匹配；
- SQL92：属性 Key/Value 上的表达式，支持 `IS NULL`、比较、`BETWEEN`、`IN`、`AND/OR` 等；
- 服务端先按 CQ 的 tag hash 过滤，再在客户端精确比对 Tag 原文；SQL92 在 Broker 端执行，异常/空值默认过滤；
- 同一 ConsumerGroup 内订阅关系（含过滤表达式）必须一致，否则可能漏消费。

来源：[消息过滤](https://rocketmq.apache.org/zh/docs/featureBehavior/07messagefilter/)、[design.md](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)。

---

## 4. 事务消息完整链路

### 4.1 两阶段流程

```text
1. Producer -> Broker：发送 Half Message
2. Broker 持久化 Half，返回成功；消息对 Consumer 不可见
3. Producer 执行本地事务
4. Producer -> Broker：COMMIT 或 ROLLBACK
   COMMIT  ：恢复原 Topic/Queue，构建索引，消息可见
   ROLLBACK：写 Op 记录，消息不投递
5. 若 Broker 未收到二次确认 / 收到 UNKNOWN：
   Broker 定时发起 check-back -> Producer Group 中任一实例
6. Producer 查本地事务状态，再次 COMMIT/ROLLBACK
7. 超过最大回查次数/超时 -> 默认回滚
```

### 4.2 Half 的“不可见”实现

- 一阶段把原 Topic/Queue 等信息存入消息属性；
- 把 Topic 替换为内部 `RMQ_SYS_TRANS_HALF_TOPIC`，Queue 也替换；
- 因为用户 Consumer 不订阅该内部 Topic，所以不可见；
- 二阶段 Commit 时读出 Half，恢复原 Topic/Queue，重新走一遍普通消息写入，生成可见索引；
- Rollback 不需要删除 CommitLog（顺序写不可删），只写 Op 标识最终状态。

### 4.3 Op Queue 与状态

- 内部 Op Topic：`RMQ_SYS_TRANS_OP_HALF_TOPIC`；
- Op 消息记录对应 Half 的存储 offset，标识该事务已 Commit/Rollback；
- Broker 通过对比 Half 与 Op 判断哪些事务未决；
- check-back 会推进 check point，避免无限回查；
- 默认回查 **15 次**（4.x 设计文档），5.x 参数约束给出回查间隔 **60s**、Half 最大超时 **4h**，超时强制回滚。

### 4.4 关键源码类（4.x）

| 类/接口 | 作用 |
|---|---|
| `TransactionalMessageService` | 事务消息服务接口 |
| `TransactionalMessageServiceImpl` | Half 写入、Op 写入、Commit/Rollback、回查扫描 |
| `TransactionalMessageBridge` | Half/Op 与普通存储之间的桥；解析/恢复原 Topic/Queue |
| `TransactionalMessageUtil` | 构造 Half/Op Topic 等工具 |
| `TransactionalMessageCheckService` | 定时回查服务 |
| `TransactionMQProducer` | 客户端事务生产者 |
| `TransactionListener` | `executeLocalTransaction` / `checkLocalTransaction` |
| `LocalTransactionState` | `COMMIT_MESSAGE` / `ROLLBACK_MESSAGE` / `UNKNOW` |

源码路径示例：

- `broker/src/main/java/org/apache/rocketmq/broker/transaction/queue/TransactionalMessageServiceImpl.java`
- `broker/src/main/java/org/apache/rocketmq/broker/transaction/queue/TransactionalMessageBridge.java`
- `client/src/main/java/org/apache/rocketmq/client/producer/TransactionMQProducer.java`

### 4.5 重要语义澄清

- 事务消息保证“本地事务 + 消息最终可见性”的最终一致；
- **不保证**下游消费与上游事务的强一致，也不保证消费端 exactly-once；
- 消费端仍需幂等/重试；
- 事务回查依赖 Producer Group 内任一存活实例，Producer 全挂时事务只能等超时回滚。

来源：[5.x 事务消息](https://rocketmq.apache.org/zh/docs/featureBehavior/04transactionmessage/)、[4.x 事务消息发送](https://rocketmq.apache.org/docs/4.x/producer/06message5/)、[参数约束（5.0）](https://rocketmq.apache.org/zh/docs/introduction/03limits/)、[design.md](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)。

---

## 5. 消费语义

### 5.1 集群 vs 广播

| 模式 | 消息分配 | Offset 存储 |
|---|---|---|
| Clustering | 同一 Group 内每个队列只分给一个 Consumer，消息被组内一个实例消费 | 服务端（Broker）保存 |
| Broadcasting | 每个 Consumer 都收到全量消息 | 客户端本地保存 |

官方说明：Clustering 下 Rebalance 可能造成少量重复消息；Offset 提交不是实时，崩溃/扩缩容会重复。

### 5.2 Push / Pull / 长轮询

- Push 是 Pull 的封装：拉取线程拉一批 -> 提交消费线程池 -> 继续拉；
- Pull 由客户端控制频率；
- 无消息时 Broker 可长轮询等待（官方存储设计写的是 30s），有消息立即返回；
- 消费并行度受队列数限制：队列数少于消费者数时，多出的消费者空闲。

### 5.3 至少一次与幂等

- RocketMQ 的投递语义是 **at-least-once**；
- 消费失败/超时 -> 重试；
- Rebalance、Offset 延迟提交、客户端崩溃都可能重复；
- 业务必须做幂等（唯一键、去重表、状态机）。

### 5.4 重试与 DLQ

- 重试 Topic：`%RETRY%{consumerGroup}`；
- 无序消息阶梯间隔：10s、30s、1m、2m、3m、4m、5m、6m、7m、8m、9m、10m、20m、30m、1h、2h；
- 默认最大重试 16 次（5.x 参数约束）；超过后进 `%DLQ%{group}`；
- 顺序消息重试间隔固定（默认 3000ms，5.x 参数约束）；
- DLQ 需要人工/工具处理，不是自动恢复。

来源：[消费者核心概念](https://rocketmq.apache.org/docs/4.x/consumer/01concept2/)、[消费重试](https://rocketmq.apache.org/zh/docs/featureBehavior/10consumerretrypolicy/)、[参数约束](https://rocketmq.apache.org/zh/docs/introduction/03limits/)。

---

## 6. 性能：官方声明、公开数据与测试条件

### 6.1 官方 benchmark 现状

- 当前官网没有稳定的 `/benchmark` 页面（直接访问为 404）；
- 可核实的官方材料是 4.9.1 Release Notes：包含一组 `ISSUE-2883` 的 Master/Slave 生产性能优化 PR，以及批量/延时/事务 benchmark 相关改进；官方博客/社区解读称 4.9.1 小消息生产 TPS 较 4.9.0 提升约 **28%**；
- 官方文档没有给出“在某硬件、某刷盘、某副本模式下”的统一 TPS 表，因此任何具体数字都必须带条件。

来源：[4.9.1 Release Notes](https://rocketmq.apache.org/release-notes/2021/08/22/4.9.1/)。

### 6.2 公开压测的可比性问题

公开数据常见 1 万～10 万+ msg/s，差异来自：

- 消息大小（128B/256B/1KB/4KB）；
- 同步/异步刷盘；
- 单机/主从/同步双写/DLedger；
- batch 大小、线程数、消费并行度；
- 磁盘（HDD/SSD/NVMe）、PageCache 命中；
- 是否开启 Trace、ACL、TLS。

因此不建议把某个“7 万 TPS”直接当作 RocketMQ 的固定指标；应固定上述条件后对比。

### 6.3 影响性能的关键设计

1. **顺序写 CommitLog**：所有 Topic 共享，避免随机写；
2. **PageCache + mmap**：写 PageCache 即 ACK（异步刷盘），读 CQ 顺序预读；
3. **CQ 定长索引**：消费不扫 CommitLog；
4. **批量/组提交**：减少 syscall 与刷盘次数；
5. **长轮询**：无消息时不空转；
6. **客户端 Rebalance**：消费并行度随队列扩展；
7. **HA 模式**：同步双写/DLedger 多数派会显著增加尾延迟；
8. **JVM/GC**：大堆、G1、PageCache 竞争会影响长稳。

### 6.4 本项目实测（仅作对照，不是 RocketMQ 官方数据）

| 环境 | 场景 | 结果 |
|---|---|---|
| Kiri 2C/8G | 3 broker Raft + namesrv，2P/4C，batch128，60s | 58,368 发送，128 失败，p50 203ms，p99 2.20s |
| Kiri 2C/8G | 同上，300s | 333,312 发送，1,152 失败，p50 143ms，p99 20.75s |
| Kiri 4C/10G | 3 broker Raft + namesrv，2P/4C，batch256，60s | 124,160 发送，256 失败，p50 224ms，p99 627ms |
| Kiri 4C/10G | 同上，300s | 435,968 发送，7,424 失败，p50 191ms，p99 7.87s |

测试条件：单机 Kiri 容器、3 broker Raft、生产/消费同机、默认日志、批量追加/CQ 批量；**不是** RocketMQ 官方 benchmark，也不代表 RocketMQ 性能。

来源：本项目 `docs/rounds/R268`、`R269`、`R270`、`R272`、`R273`。

---

## 7. 协议与 SDK

### 7.1 Remoting 协议

RocketMQ 自定义 Remoting 帧：

```text
4B 总长度
4B：1B 序列化类型 + 3B Header 长度
N B Header（JSON 等）
M B Body（消息体二进制）
```

Header 主要字段：

| 字段 | 含义 |
|---|---|
| code | 请求/响应码 |
| language | 客户端语言 |
| version | 版本 |
| opaque | 请求 ID，响应原样返回 |
| flag | 普通 RPC / oneway |
| remark | 备注/错误信息 |
| extFields | 自定义扩展字段（Map<String,String>） |

通信方式：sync、async、oneway；服务端基于 Netty Reactor 多线程模型。

来源：[design.md](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)。

### 7.2 gRPC / Proxy（5.x）

- gRPC SDK 使用 Protocol Buffers + gRPC，接口由 `rocketmq-apis` 定义；
- 5.x 客户端通常连 Proxy（gRPC），Proxy 再适配到 Broker/NameServer；
- Proxy 可 Local（与 Broker 同进程）或 Cluster（独立部署）；
- 4.x Remoting SDK 兼容 4.x/5.x 服务端；gRPC SDK 只支持 5.x 服务端；
- Remoting SDK 与 gRPC SDK 的 API 不兼容，迁移需要改代码。

来源：[SDK 概览](https://rocketmq.apache.org/zh/docs/sdk/01overview/)、[部署方式](https://rocketmq.apache.org/zh/docs/deploymentOperations/01deploy/)。

### 7.3 Java SDK 主要 API

- Producer：`DefaultMQProducer`（`send`/`sendOneway`/batch）、`TransactionMQProducer`（`sendMessageInTransaction`）；
- Consumer：`DefaultMQPushConsumer`、`DefaultMQPullConsumer`、`LitePullConsumer`；
- 管理：`MQAdmin`、`DefaultMQAdminExt`；
- 事务监听：`TransactionListener`；
- 顺序：`MessageQueueSelector`；
- 过滤：`SubscriptionData`/`FilterExpression`。

4.x/5.x 兼容要点：

1. 4.x Remoting SDK 可连 5.x 服务端（官方兼容表）；
2. 5.x gRPC SDK 不能连 4.x 服务端；
3. 5.x 事务、定时、消费 API 与 4.x 不兼容；
4. 5.x 推荐 Proxy；4.x 可直连 Broker（也可经 Proxy 的 Remoting 端口）。

---

## 8. 运维与高可用

### 8.1 故障转移

- 传统主从：Master 宕机后 Slave 可继续被消费，但**不会自动升主**（旧模式）；
- Controller 模式：Controller 从 SyncStateSet 选新 Master，Broker 自动切角色；
- DLedger 模式：Raft 多数派选主，3+ 副本；
- Controller 自身需 3+ 副本才能容错；单副本 Controller 故障只影响切换能力，不影响已有集群收发。

### 8.2 脑裂

- 传统主从依赖运维/外部脚本，存在双主风险；
- Controller 模式通过 Controller 的 Raft 共识和 SyncStateSet 约束 Master 唯一性；
- `enableElectUncleanMaster=true` 允许从 SyncStateSet 外选主，可能选到落后副本，丢消息，默认 false；
- 旧 Master 需要 fence/只读，防止双写。

### 8.3 消息堆积与冷热读

- 堆积时 CQ 仍顺序读，PageCache 预读，CQ 读性能接近内存；
- CommitLog 随机读，PageCache 未命中变成磁盘随机读，尾延迟升高；
- 消费能力不足时先扩消费者，但受队列数限制；
- 冷读受磁盘 IOPS/IO 调度影响，SSD + Deadline 调度更好。

### 8.4 过期文件删除

- 按**存储时长**（默认 72h，可配置）清理，不按是否消费；
- 以 Broker 节点为粒度，不按 Topic/Queue 单独保留；
- 磁盘不足时即使未到期也会强制清理，实际保留时间可能小于配置；
- 清理 CommitLog 旧文件时，CQ/IndexFile 中对应索引也会失效/清理。

来源：[消息存储和清理机制](https://rocketmq.apache.org/zh/docs/featureBehavior/11messagestorepolicy/)。

### 8.5 PageCache 压力

- 异步刷盘依赖 PageCache，写入过快会触发脏页回写，造成抖动；
- CommitLog 随机读会挤占 PageCache；
- 大消息/高吞吐时需控制刷盘、预留内存、监控脏页；
- 同步刷盘可降低丢消息风险但显著降低吞吐。

---

## 9. RocketMQ 的不足与可改进点（Rust 重写依据）

1. **JVM/GC 尾延迟**：大堆、G1、Full GC 会造成长尾；Rust 无 GC，内存和延迟更可控。
2. **存储耦合**：所有 Topic 共享 CommitLog，单 Broker 写放大；CQ/IndexFile 需要异步构建，存在可见性延迟；缺少按 Topic/租户隔离。
3. **IndexFile 固定大小/哈希冲突**：400MB 固定文件、哈希链表冲突会退化；需要重建/清理策略。
4. **同步刷盘性能代价大**：金融级可靠性与吞吐难兼得；组提交/IO 调度可优化。
5. **主从模式脑裂/切换复杂**：传统主从无自动切换；DLedger 与 Controller 两套模式数据格式不兼容，升级困难。
6. **事务消息最终一致**：check-back 有延迟，依赖 Producer Group 存活；不是 exactly-once；业务必须幂等。
7. **消费重复**：Rebalance/Offset 提交导致重复，at-least-once；缺少内置消费幂等。
8. **DLQ 人工处理**：死信需要额外工具/流程，自动恢复能力弱。
9. **4.x 延时固定 18 级**：业务不灵活；5.x 虽支持任意时间戳，但最大 24h、默认秒级精度，且同一时刻大量定时消息有压力。
10. **NameServer 最终一致**：路由变更非强一致；故障时客户端可能短时间拿到旧路由。
11. **协议/SDK 分裂**：Remoting 与 gRPC 两套 API 不兼容；5.x 迁移需要改代码。
12. **可观测性依赖外挂**：Metrics/Trace/Dashboard 需额外组件，Trace Topic 增加存储和链路开销。
13. **大集群运维复杂**：NameServer、Broker、Proxy、Controller、DLedger 多组件组合，升级/扩缩容约束多。
14. **SQL92 过滤能力有限**：不是完整 SQL，异常/空值默认过滤，BloomFilter 有假阳性/维护成本。
15. **存储格式升级不兼容**：DLedger 与 Controller 数据格式不同，官方明确不支持带数据原地升级。

---

## 10. 参考链接

- [RocketMQ 设计（中文）](https://raw.githubusercontent.com/apache/rocketmq/master/docs/cn/design.md)
- [Message Storage（英文）](https://raw.githubusercontent.com/apache/rocketmq/master/docs/en/Design_Store.md)
- [5.0 速览](https://rocketmq.apache.org/zh/version/)
- [部署方式（5.0）](https://rocketmq.apache.org/zh/docs/deploymentOperations/01deploy/)
- [主备自动切换](https://rocketmq.apache.org/docs/deploymentOperations/03autofailover/)
- [Controller 设计](https://raw.githubusercontent.com/apache/rocketmq/develop/docs/en/controller/design.md)
- [4.x 延迟消息](https://rocketmq.apache.org/docs/4.x/producer/04message3/)
- [5.x 定时/延时消息](https://rocketmq.apache.org/zh/docs/featureBehavior/02delaymessage/)
- [5.x 事务消息](https://rocketmq.apache.org/zh/docs/featureBehavior/04transactionmessage/)
- [4.x 事务消息](https://rocketmq.apache.org/docs/4.x/producer/06message5/)
- [消费者核心概念](https://rocketmq.apache.org/docs/4.x/consumer/01concept2/)
- [消费重试](https://rocketmq.apache.org/zh/docs/featureBehavior/10consumerretrypolicy/)
- [消息存储与清理](https://rocketmq.apache.org/zh/docs/featureBehavior/11messagestorepolicy/)
- [消息过滤](https://rocketmq.apache.org/zh/docs/featureBehavior/07messagefilter/)
- [参数约束](https://rocketmq.apache.org/zh/docs/introduction/03limits/)
- [SDK 概览](https://rocketmq.apache.org/zh/docs/sdk/01overview/)
- [4.9.1 Release Notes](https://rocketmq.apache.org/release-notes/2021/08/22/4.9.1/)
