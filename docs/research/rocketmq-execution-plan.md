# RocketMQ 对标执行规划（结合差距与优先级）

> 来源：`docs/research/mq-rust-gap-analysis.md` 第二节（现状）与第三节（改进项）。  
> 原则：先硬缺口、后接入层；每项必须有行为/重启/崩溃验收；不做无依据兼容宣称。

---

## 1. 目标分层

| 层级 | 目标 | 完成标志 |
|---|---|---|
| L1 现状 | 4.9.8 Remoting 子集 | 已有；README 明确非 5.x |
| L2 存储/语义 | IndexFile、mmap、刷盘、文件布局、事务 Half/Op、广播 | 可对标 RocketMQ 核心存储/消费语义 |
| L3 5.x 接入 | Proxy + gRPC 数据面 + TimerWheel | 5.x gRPC SDK 可收发 |
| L4 生态/HA | Controller/DLedger、Trace Topic、SQL92 完整、性能矩阵 | 可混部/可规模化 |

---

## 2. 工作分解与轮次

### R1（本轮）：规划 + IndexFile 核心

- 本文件、执行清单；
- `mq-store/src/index.rs`：
  - 40B Header（begin/end timestamp、begin/end phyOffset、slotCount、indexCount）；
  - 5,000,000 Slot × 4B；
  - 20,000,000 Index × 20B（keyHash、phyOffset、timeDiff、nextIndex）；
  - 文件总大小 420,000,040；
  - `put` / `get`（哈希冲突链）/ `query_by_time` / reopen；
- 单测：小容量文件、冲突、重启、时间区间。

**验收**：`cargo test -p mq-store` 通过；默认容量常量与 RocketMQ 一致。 **状态：✅ R274**

### R2：IndexFile 接入 Broker + Key 查询

- BrokerStore 初始化 `store/index/` 下的 IndexFile；
- 消息写入时按 `topic#UNIQ_KEY`、`KEYS` 建索引；
- 新增查询 API（Admin `/index/query?key=&from=&to=`）；
- 重启扫描 CommitLog 重建/校验；
- 测试：Java SDK/MQAdmin 按 key 查询；1M 条；重启。

**验收**：按 key 返回正确消息；重启后仍可查；哈希冲突不丢。 **状态：✅ R275（Admin 查询；Java 请求码待补）**

### R3：mmap + 刷盘

- `memmap2` 封装 MappedFile（CommitLog/CQ/IndexFile）；
- `--flush-disk-type SYNC|ASYNC`、`--flush-interval-ms`、`--flush-least-pages`；
- kill -9/重启恢复；
- sync 模式已 ACK 0 丢失；async 可检测损失。

**状态：🟡 R276 sync/async 刷盘；R277 IndexFile mmap；R287 CommitLog 读 mmap；R288 CQ mmap 回退；R289 修复 CQ repair 生命周期，可重试 CQ mmap。**

### R4：文件布局对齐

- CommitLog 默认 1GB、20 位命名；
- CQ 默认 30 万条/5.72MB；
- IndexFile 400MB；
- 保留小段测试参数。

**状态：🟡 R278 默认段大小/CQ 条目已对齐；20 位文件名待续。**

### R5：事务 Half/Op Topic

- `RMQ_SYS_TRANS_HALF_TOPIC`、`RMQ_SYS_TRANS_OP_HALF_TOPIC`；
- Commit 恢复原 Topic/Queue、重建索引；
- Rollback 写 Op；
- check-back 60s/15 次/4h 超时；
- 与 4.x `TransactionMQProducer` 行为测试。

**状态：🟡 R281–R285 Half/Op Topic + checkpoint；R286 从 Op Topic CQ 恢复 op_done。offset 级 checkpoint 待续。**

### R6：广播消费与重试/DLQ

- MessageModel.BROADCASTING + 本地 offset；
- 重试阶梯/最大次数/DLQ；
- 2 消费者广播全量、集群单份。

**状态：✅ R279 Broker 侧模型/offset；R280 Java 广播 E2E 20/20+20/20；集群重复为 at-least-once。**

### R7：Proxy + gRPC

- 新增 `mq-proxy` crate（rocketmq-apis protobuf）；
- Local/Cluster 模式；
- 5.x Java gRPC SDK 收发；
- 4.x Remoting 不回归。

### R8：Controller/DLedger 兼容

- SyncStateSet、MasterEpoch、EpochFile；
- 或明确 out-of-scope + 禁止混部声明；
- kill Master/分区/旧主 fence。

### R9：Trace Topic 与 SQL92

- `RMQ_SYS_TRACE_TOPIC`；
- 补全 SQL92 语法/BloomFilter。

### R10：性能矩阵

- 2C8G/4C10G/8C16G × HDD/SSD × sync/async × batch × 副本；
- 60s/300s/1h；
- 与 RocketMQ 同条件对比。

---

## 3. 依赖关系

```text
R1 IndexFile 核心
  -> R2 Broker 接入/查询
  -> R3 mmap/刷盘
  -> R4 布局对齐
  -> R5 事务 Half/Op
  -> R6 广播/重试
  -> R7 Proxy/gRPC
  -> R8 Controller
  -> R9 Trace/SQL92
  -> R10 性能矩阵
```

R7 可与 R5/R6 并行；R8 依赖 R3/R4 的存储稳定。

---

## 4. 每轮 Definition of Done

```text
1. 代码/文档变更
2. cargo fmt --all
3. cargo clippy --workspace --all-targets -- -D warnings
4. cargo test --workspace（记录数量）
5. 对应行为/重启/崩溃测试
6. docs/rounds/Rxxx-*.md
7. README/15/20/check-docs 更新
8. git commit + tag + push
```

---

## 5. 风险与边界

- 5.x Proxy/gRPC 是独立大工程，不能以“gRPC Admin 已有”冒充；
- DLedger/Controller 与现有 openraft 数据格式不同，混部需单独设计；
- IndexFile 的哈希算法若要与 RocketMQ 文件级兼容，需核对 `UtilAll.hash`；首版先保证本实现正确，文档标注差异；
- mmap 在 Windows/Linux 行为不同，需双平台测试；
- 性能数据必须标注 Kiri/容器/单机条件，不能与官方 benchmark 直接比较。
