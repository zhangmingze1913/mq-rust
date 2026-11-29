# RocketMQ 对标执行规划与步骤

> 依据：`docs/research/rocketmq-architecture-notes.md`、`docs/research/mq-rust-gap-analysis.md`。  
> 原则：先补“事实基线/兼容边界”，再补存储与协议硬缺口；每阶段有可验证验收，不把“行为相似”说成“架构兼容”。

---

## 0. 目标与验收口径

### 0.1 目标分层

| 层级 | 目标 | 说明 |
|---|---|---|
| L1（当前） | RocketMQ 4.9.8 Remoting 子集兼容 | Java 4.9.8/5.3.4 Remoting SDK 可收发；不承诺 5.x gRPC |
| L2 | 存储/事务/消费核心对齐 | IndexFile、mmap、刷盘、广播、事务 Half/Op |
| L3 | 5.x 接入层 | Proxy + gRPC 数据面 + TimerWheel |
| L4 | 与 RocketMQ 集群互操作 | DLedger/Controller 兼容、Trace Topic、SQL92 完整 |

### 0.2 验收原则

- 每个能力必须有**行为测试 + 重启/崩溃测试 + 文档声明**；
- 性能必须写清 CPU/内存/磁盘/复制/批量/刷盘条件；
- 不宣称“exactly-once”“完全兼容”“RocketMQ 5.x 兼容”，除非有对应证据。

---

## 1. 立即执行（Step 0，本轮完成）

| 步骤 | 内容 | 产物 | 状态 |
|---|---|---|---|
| 0.1 | 事实型研究笔记 | `docs/research/rocketmq-architecture-notes.md` | ✅ 本轮 |
| 0.2 | 当前项目差距评估 | `docs/research/mq-rust-gap-analysis.md` | ✅ 本轮 |
| 0.3 | 对标执行规划 | 本文件 | ✅ 本轮 |
| 0.4 | README/索引加入研究入口 | `README.md`、`docs/20-交付索引.md` | ✅ 本轮 |
| 0.5 | 回归门禁 | `cargo fmt/clippy/test` | ✅ 本轮 |

---

## 2. P0：存储硬缺口（建议 2–3 周）

### 2.1 IndexFile（Key/Time 查询）

**目标**：实现 RocketMQ IndexFile 兼容的文件结构与查询路径。

**实现步骤**

1. `mq-store/src/index.rs`：
   - Header 40B：`beginTimestamp`、`endTimestamp`、`beginPhyOffset`、`endPhyOffset`、`hashSlotCount`、`indexCount`；
   - Slot Table：5,000,000 × 4B；
   - Index Table：20,000,000 × 20B（keyHash 4B、phyOffset 8B、timeDiff 4B、nextIndex 4B）；
   - 文件大小 `40 + 5_000_000*4 + 20_000_000*20 = 420_000_040`；
   - 写入：key hash → slot → 头插链表；冲突链 nextIndex。
2. Broker：
   - 消息落 CommitLog 后，异步/批量写 IndexFile；
   - `topic + "#" + UNIQ_KEY` 与 `KEYS` 属性多 key；
   - 查询 `QUERY_MESSAGE` by key/time（4.x 请求码），返回消息列表；
   - 重启重建：扫描 CommitLog 重建 IndexFile（或持久化 header + 校验）。
3. 管理接口：`GET /index/query?key=&from=&to=`。
4. 测试：
   - 100 万条、多 key、哈希冲突、重启后查询；
   - 按时间区间查询；
   - 索引文件大小/槽位/条目数校验。

**验收**：Java `MQAdmin`/SDK 按 key 查询返回正确消息；重启后仍可查；1M 条无丢索引。

### 2.2 mmap 与刷盘

**目标**：把 CommitLog/CQ/IndexFile 改为 mmap；提供同步/异步刷盘选项。

**步骤**

1. `mq-store` 引入 `memmap2`，封装 `MappedFile`（1GB CommitLog、CQ 5.72MB、IndexFile 400MB）；
2. 写入 `MappedByteBuffer` 等价写指针；`force()` 支持 sync flush；
3. Broker 参数：
   - `--flush-disk-type ASYNC|SYNC`；
   - `--flush-interval-ms`（异步）；
   - `--flush-least-pages`；
4. 崩溃恢复：截断未完成记录、校验 CRC、重建 CQ/Index；
5. 测试：kill -9、掉电模拟、sync/async 延迟/丢失边界。

**验收**：sync 模式 kill 后已 ACK 消息 0 丢失；async 模式允许少量丢失且可检测；吞吐对比记录。

### 2.3 CommitLog 默认布局对齐

- 默认段 1GB、文件 20 位命名（可通过参数保留 256MB 测试模式）；
- CQ 默认 30 万条/文件（5.72MB）；
- IndexFile 400MB；
- 文档注明与 RocketMQ 文件布局的差异。

---

## 3. P1：事务与消费语义（2–3 周）

### 3.1 事务 Half/Op Topic 对齐

- 引入内部 Topic `RMQ_SYS_TRANS_HALF_TOPIC`、`RMQ_SYS_TRANS_OP_HALF_TOPIC`；
- Half 消息保存原 topic/queue 到属性；
- Commit：恢复原 topic/queue，重新写普通消息并建索引；
- Rollback：写 Op 消息，不投递；
- 回查：扫描 Half 与 Op 差异，按 60s 间隔、最大 15 次/4h 超时；
- 保留现有 TC，但改为“事务状态协调器”而非唯一存储；
- 测试：kill Producer、kill Broker、重复 commit、超时回滚、跨副本。

**验收**：与 4.x Java `TransactionMQProducer` 行为一致；内部 Topic 可被管理工具识别；重启恢复。

### 3.2 广播消费

- 解析 `MessageModel.BROADCASTING`；
- 广播 offset 本地存储（客户端或 broker 标记）；
- 同一 Group 每个实例收到全量；
- 测试：2 消费者广播各收全量；集群模式只收一份。

### 3.3 消费重试/DLQ 对齐

- `%RETRY%{group}` / `%DLQ%{group}`；
- 重试阶梯 10s…2h、最大 16 次、顺序固定 3s；
- SimpleConsumer 不可见时间（若实现）；
- 测试：失败 16 次后 DLQ；DLQ 可查询/重投。

---

## 4. P1：5.x Proxy 与 gRPC（3–4 周）

### 4.1 决策

- 若目标是 5.x 客户端兼容：必须实现 Proxy + gRPC 数据面；
- 若继续 L1：明确写入 README“不支持 5.x gRPC SDK”，不要用 5.3.4 Remoting 通过冒充 5.x 兼容。

### 4.2 实现

1. 新增 `mq-proxy` crate：
   - gRPC 服务（Producer/Consumer/Admin）基于 `rocketmq-apis` protobuf；
   - 无状态，转发到 Broker/NameServer；
   - Local/Cluster 两种启动模式；
2. Broker 增加内部 Remoting 客户端/转发；
3. 认证、限流、路由缓存；
4. 测试：官方 Java gRPC SDK 5.x 收发；Proxy 重启；多 Proxy 水平扩展。

**验收**：5.x Java gRPC SDK 15/15；4.x Remoting 仍兼容；Proxy 无状态。

---

## 5. P2：HA/Controller 与可观测（3–4 周）

### 5.1 Controller/DLedger

- 评估是否兼容 RocketMQ Controller（SyncStateSet、EpochFile、MasterEpoch）；
- 若兼容：实现 Controller 客户端/服务、Broker 角色切换、日志截断；
- 若不兼容：文档明确“仅 openraft 自研，不与 RocketMQ 集群混部”；
- 测试：kill Master、网络分区、旧主 fence、落后副本追平。

### 5.2 Trace Topic

- 用 `RMQ_SYS_TRACE_TOPIC` 替代/并行本地 JSONL；
- Trace 消息格式对齐 RocketMQ（TraceBean/TraceContext）；
- 采样、异步、轮转；
- 测试：全链路 trace 查询。

### 5.3 SQL92 完整语法

- 对照 RocketMQ filter 语法补全；
- BloomFilter/表达式缓存；
- 测试：异常/空值/类型不匹配。

---

## 6. P3：性能与规模化（持续）

### 6.1 测试矩阵

| 维度 | 取值 |
|---|---|
| CPU/内存 | 2C8G、4C10G、8C16G |
| 磁盘 | HDD、SSD/NVMe |
| 刷盘 | sync、async |
| 复制 | 单机、主从异步、同步双写、Raft 3 副本 |
| 批量 | 1、64、128、256、512 |
| 消费 | Push/Pull、1/4/20 线程 |
| 时长 | 60s、300s、600s、1h |

### 6.2 优化顺序

1. mmap + 批量/组提交；
2. CQ/IndexFile 异步构建；
3. 锁拆分（CQ/dedup/topic）；
4. Raft RPC 批量化/零拷贝；
5. 多队列/多 leader；
6. 生产/消费分离部署。

### 6.3 验收

- 固定条件后对比 RocketMQ 同机/同盘；
- 记录 p50/p99/失败/资源；
- 不达目标时标注“硬件/架构限制”，不做无依据宣称。

---

## 7. 里程碑

| 里程碑 | 内容 | 验收 |
|---|---|---|
| M0 | 事实基线 + 差距 + 规划 | 本轮文档、回归通过 |
| M1 | IndexFile + mmap + 刷盘 | key/time 查询、崩溃恢复 |
| M2 | 事务 Half/Op + 广播 + 重试对齐 | Java 4.x 行为一致 |
| M3 | Proxy + gRPC | 5.x gRPC SDK 收发 |
| M4 | Controller/Trace/SQL92 | 故障切换、Trace 查询 |
| M5 | 性能矩阵 | 2C8G/4C10G/SSD 数据 |

---

## 8. 本轮执行结果

```text
已完成：研究笔记、差距评估、执行规划、README/索引入口、回归门禁。
未完成：IndexFile、mmap、刷盘、Proxy、事务 Half/Op、广播、Controller。
下一步：M1 的 IndexFile（先文件结构 + 查询 + 重启重建，再接 mmap）。
```
