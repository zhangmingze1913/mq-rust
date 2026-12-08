# MQ-rust

> Rust 实现的分布式事务消息中间件，兼容 Apache RocketMQ 4.9.x Remoting 协议与 Java SDK。
> 面向电商/金融等对“低延迟、高可靠、可审计、最终一致”有要求的场景。

- **当前阶段**：R1–R943；R571 完成对标复评、R572–R576 补齐 4.9.8 语义、R577–R579 NameServer 动态路由、R580–R584 磁盘布局对齐、R585–R588 HA、R589–R593 mq-client、R594–R614 5.x gRPC、R615–R628 读扩散/SLAVE/性能/配置化/重试/锁/通知、R629–R630 5.x SDK 装置与诊断、R631 官方 4.9.8 SDK 收发冒烟、R632–R633 错误响应与连接保活、R634 一键 SDK 冒烟脚本、R635 官方 5.x SDK 收发通过、R636 Settings/CRC32、R637–R638 长轮询/Notify、R639–R640 PushConsumer 与失败重投、R641 DLQ 与 harness 修复、R642–R644 FIFO 订阅/DLQ/配置化/队头串行、R645–R646 Docker/k3s 容器验证、R647 5.x RPC 覆盖矩阵、R648 4.9.8 topic 管理码、R649 303/321 管理码、R650 4.9.8 CommitLog 导入、R651 Broker 统计码 315、R652 SCHEDULE_TOPIC 镜像、R653 延时恢复、R654 取消墓碑、R655 plain_acl.yml 兼容、R656 管理命令 ACL、R657 生产者表码、R658 就绪探针接 Raft、R659 Raft 分叉截断验证、R660 迁移目录/反向导出、R661 CommitLog 清理码、R662 消费统计码、R663 307 降级实现、R664 abort/checkpoint、R665 管理面 abort、R666 真实 4.9.8 数据验证、R667 迁移闭环、R668 快照快速启动、R669 Trace 4.9.8 模型、R670 三节点 Raft 集群、R671 leader 故障切换、R672 失联节点演练、R673 分区脚本、R674 阶段复核、R675 百万级基准、R676 trace topic 接收、R677 回放优化、R678–R681 lazy 启动、profile、达标与开关；R682–R938 的异步优化、系统调优与验证见 [docs/33](docs/33-对标复评与实施计划.md)、[docs/39](docs/39-性能对标结果.md)–[docs/47](docs/47-monoio评估.md) 与 `docs/rounds/R682`–`R938`
- **测试**：341 项 Rust 测试通过（R941，2026-12-08，WSL Ubuntu 24.04）；RocketMQ 4.9.8 Java SDK 回归为历史结果（当前宿主无 JDK）
- **性能口径**：对外以 **release** 为准。同批中位：异步 17,123 vs 15,049 TPS、同步 8,065 vs 5,056（p99 约 1/3），见 [docs/39](docs/39-性能对标结果.md) §45/§54、[docs/42](docs/42-整体性能指标.md) §8–§9 与 [docs/43](docs/43-优化结论表.md)
- **性能**：单条 100k 长跑 **9,347 TPS**；1M 长跑 **8,438 TPS/0 失败**；批量 64 条 **24,982 msg/s**；消费 20 线程 **11,130 TPS**；三副本 Raft 批量 256：600s **1.0–1.14M**、1200s **1.43M**，无 Raft 600s **4.92M**
- **目标**：兼容 RocketMQ 协议/SDK 的单机事务消息中间件 + TC Raft 集群

---

## 1. 架构

```text
Producer/Consumer (RocketMQ Java SDK)
        │ Remoting 4.9.8
        ▼
   mq-namesrv  ◄──── 路由/集群信息
        │
        ▼
   mq-broker
   ├─ CommitLog（分片、CRC、恢复）
   ├─ ConsumeQueue（持久化索引、冷读）
   ├─ msgId/key 索引
   ├─ Half / retry / delay WAL
   ├─ consumer offset 持久化
   └─ TC outbox / reconciliation
        │ HTTP
        ▼
   mq-tc ×3（openraft TCP Raft + WAL + snapshot + 压缩）
```

设计文档见 [00-项目总览](docs/00-项目总览.md)、[06-技术架构](docs/06-技术架构.md)、[04-关键关注点](docs/04-关键关注点.md)。

**RocketMQ 对标研究**：
- [RocketMQ 事实型研究笔记](docs/research/rocketmq-architecture-notes.md)
- [MQ-rust 差距评估](docs/research/mq-rust-gap-analysis.md)
- [对标执行规划](docs/research/rocketmq-alignment-plan.md)
- [实施状态（R274–R294）](docs/research/rocketmq-implementation-status.md)

---

## 2. 已实现功能

| 维度 | 状态 |
|---|---|
| 普通消息 / 同步 / 异步 / oneway | ✅ Java SDK 15/15 |
| Push / Pull / 长轮询 / 心跳 | ✅ |
| Tag / SQL92 | ✅ |
| 顺序消息 | ✅ 50 条有序 |
| 批量消息 | ✅ |
| 延时消息 / 任意投递时间 | ✅ 18 级 + `__STARTDELIVERTIME` |
| 事务消息 | ✅ commit/rollback/check-back/超时 |
| 死信 DLQ | ✅ attempts=2、dlq=1 |
| 重试 / Rebalance | ✅ |
| 幂等生产 | ✅ `(topic,msgId)` |
| 人工事务干预 | ✅ `POST /tx/{id}/commit|rollback` |
| 消费位点持久化 | ✅ `offsets` 日志 + 启动/周期压缩 |
| 消费 Inbox | ✅ `POST /inbox/{group}/{msg_id}` |
| 存储观测 | ✅ R40（`/stats` + `/metrics` gauges） |
| CommitLog 字节 | ✅ R84（`commitlog_bytes`） |
| 消息保留上限 | ✅ R42（条数/字节/TTL） |
| Retention 段删除 | ✅ R76（对齐段直接删除，否则重写） |
| Retention 指标 | ✅ R56（`retained_dropped_total`） |
| 按 Topic 统计 | ✅ R57（`/stats` `topics_detail`） |
| ConsumeQueue 持久化 + 冷读 | ✅ 单/多分片 + 可配置分段 |
| CommitLog 分段 | ✅ R86（`--commitlog-segment-bytes`） |
| CommitLog 段回收 | ✅ R88（Retention 后删整段） |
| 物理偏移持久化 | ✅ R91（重启/复制/trim 一致） |
| msgId 索引 | ✅ `index` 日志 |
| TC 三节点 TCP Raft | ✅ 多进程、kill leader、follower 读 |
| TC 状态 WAL / Raft log / snapshot / 压缩 | ✅ |
| Broker↔TC 多地址 + outbox | ✅ TC 宕机/重启补齐 |
| Broker 按 TC 决策收口 Half | ✅ SDK E2E |
| 原生等价部署 | ✅ `deploy/native` |
| Docker/K8s 资产 | 🟡 `deploy/Dockerfile`、compose、`k8s/mq-rust.yaml` 已备，未实测 |
| 5 万 TPS | 🟡 100k 长跑 9,347；短跑 6.0–6.6k |
| ACL/TLS/gRPC | 🟡 AccessKey + Signature + Topic 权限 + IP/CIDR/热更新；TLS/gRPC/group 权限未完成 |
| 消息轨迹 | ✅ R78/R79（send/pull + 事务/死信） |
| Broker 主从复制 + 重放 + 自动切换 + ack | ✅ `--promote-to`；`GET /replica` 返回累计 ack |
| 旧主路由栅栏 | ✅ R44（`--fence-url`，路由不符只读） |
| 同步复制 ACK | ✅ R58（`--sync-replicate`，等待副本确认） |
| 路由 epoch 栅栏 | ✅ R45（epoch 持久化，旧 epoch 仍只读） |
| 事件驱动栅栏 | ✅ R46（Namesrv `--fence-notify` → Broker `/fence`） |
| 栅栏鉴权 | ✅ R47（`--fence-token`，Bearer） |
| Admin 鉴权 | ✅ R48（Namesrv `--admin-token`） |
| Broker Admin 鉴权 | ✅ R49（`--admin-token`，401/200） |
| Namesrv 路由持久化 | ✅ R52（`--route-file`） |

---

## 3. 文档地图

| 文档 | 内容 |
|---|---|
| [00-项目总览](docs/00-项目总览.md) | 目标、边界、里程碑 |
| [01-NSQ架构分析](docs/01-NSQ架构分析.md) | NSQ 架构与取舍 |
| [02-RocketMQ架构分析](docs/02-RocketMQ架构分析.md) | CommitLog/CQ/HA/事务 |
| [03-功能图谱](docs/03-功能图谱.md) | RocketMQ 功能对照 |
| [04-关键关注点](docs/04-关键关注点.md) | 一致性、可用性、性能、安全 |
| [05-事务性设计](docs/05-事务性设计.md) | Half/Op/check-back/幂等 |
| [06-技术架构](docs/06-技术架构.md) | Rust 分层与数据流 |
| [07-Rust技术选型](docs/07-Rust技术选型.md) | Tokio/openraft/bytes 等 |
| [08-实现方案](docs/08-实现方案.md) | 阶段划分 |
| [09-路线图与迭代计划](docs/09-路线图与迭代计划.md) | 当前进度 |
| [10-测试与验收](docs/10-测试与验收.md) | 兼容/功能/性能/混沌 |
| [11-性能基准与容量规划](docs/11-性能基准与容量规划.md) | 指标与容量公式 |
| [12-可观测性与监控图谱](docs/12-可观测性与监控图谱.md) | `/metrics`、Prometheus |
| [13-第一轮执行记录](docs/13-第一轮执行记录.md) | 首轮协议核对与实现 |
| [14-源码核对记录](docs/14-源码核对记录.md) | 协议字段核对 |
| [15-交付清单](docs/15-交付清单.md) | 交付物与验收矩阵 |
| [R30-最终状态](docs/rounds/R30-final.md) | 完成度评估与 1.0 差距 |
| [R31-最终回归](docs/rounds/R31-final-regression.md) | R30 后全链路回归 |
| [R32-原生栈复验](docs/rounds/R32-native-final.md) | 5 端口 + SDK/事务/Inbox |
| [R33-一致性检查](docs/rounds/R33-consistency.md) | 质量/文档/YAML/二进制 |
| [R34-80轮封版](docs/rounds/R34-final-80.md) | 最终完成度与 backlog |
| [R35-性能实验](docs/rounds/R35-perf-experiments.md) | 多连接/索引写优化（负结果） |
| [R36-批量性能](docs/rounds/R36-batch-performance.md) | 16/64 条批量测速 |
| [R37-并发一致性](docs/rounds/R37-concurrency.md) | 8 线程 ×100 条压力测试 |
| [R38-CQ修复](docs/rounds/R38-cq-repair.md) | 启动校验/重写 CQ |
| [R39-队列调优](docs/rounds/R39-queue-tuning.md) | 4/8/16 队列对比 |
| [R40-存储统计](docs/rounds/R40-admin-stats.md) | `/stats` API |
| [R41-崩溃恢复](docs/rounds/R41-crash-recovery.md) | kill 后 15/15 恢复 |
| [R42-Retention](docs/rounds/R42-retention.md) | 每队列保留上限 |
| [R44-路由栅栏](docs/rounds/R44-router-fencing.md) | 旧主只读 |
| [R45-Epoch栅栏](docs/rounds/R45-epoch-fencing.md) | 旧 epoch 仍只读 |
| [R46-事件栅栏](docs/rounds/R46-event-fencing.md) | 路由变更即时通知 |
| [R47-栅栏鉴权](docs/rounds/R47-fence-token.md) | Bearer token + body 修复 |
| [R48-Admin鉴权](docs/rounds/R48-admin-auth.md) | Namesrv 401/200 |
| [R49-Broker鉴权](docs/rounds/R49-broker-admin-auth.md) | `/stats` 401/200 |
| [R50-100轮里程碑](docs/rounds/R50-milestone-100.md) | 最终回归与完成度 |
| [R51-批量扫描](docs/rounds/R51-batch-sweep.md) | 16/64/1024 条对比 |
| [R52-路由持久化](docs/rounds/R52-route-persistence.md) | 重启保留地址/epoch |
| [R54-原生复验](docs/rounds/R54-native-revalidation.md) | 5 端口 + 15/15 |
| [R55-ACL原型](docs/rounds/R55-acl-prototype.md) | AccessKey 白名单 |
| [R56-Retention指标](docs/rounds/R56-retention-metric.md) | 丢弃计数 |
| [R57-Topic统计](docs/rounds/R57-topic-stats.md) | `/stats` 明细 |
| [R58-同步复制](docs/rounds/R58-sync-replication.md) | ack 等待/超时 |
| [R59-全量回归](docs/rounds/R59-full-regression.md) | Tag 首次 flake |
| [R60-Tag稳定性](docs/rounds/R60-tag-stability.md) | 5 次 3/3 通过 |
| [R61-版本接口](docs/rounds/R61-version-endpoint.md) | `/version` |
| [R62-缺口刷新](docs/rounds/R62-readme-gaps.md) | README 对齐 |
| [R63-交付终检](docs/rounds/R63-delivery-consistency.md) | 构建/文档/YAML |
| [R64-验收矩阵](docs/rounds/R64-acceptance-matrix.md) | 证据项刷新 |
| [R65-环境终审](docs/rounds/R65-environment-audit.md) | 无容器运行时 |
| [R66-最终差距](docs/rounds/R66-final-gap.md) | 116 轮完成度 |
| [R67-Git快照](docs/rounds/R67-git-snapshot.md) | 本地版本库 |
| [R68-最终收口](docs/rounds/R68-final-closure.md) | 118 轮结论 |
| [R69-ACL签名](docs/rounds/R69-acl-signature.md) | HMAC 校验 |
| [R70-ACL权限](docs/rounds/R70-acl-policy.md) | Topic 读/写 |
| [R71-ACL热更新](docs/rounds/R71-acl-hot-reload.md) | 周期重载 |
| [R72-ACL IP](docs/rounds/R72-acl-ip.md) | 来源 IP 白名单 |
| [R73-CQ分段](docs/rounds/R73-cq-segments.md) | 100k 条/段 |
| [R74-分段性能](docs/rounds/R74-segmented-cq-perf.md) | 9,164 TPS 无回归 |
| [R75-段大小配置](docs/rounds/R75-cq-segment-config.md) | 跨段 60/60 |
| [R76-Retention段删](docs/rounds/R76-retention-segment-drop.md) | 对齐删除 |
| [R77-ACL CIDR](docs/rounds/R77-acl-cidr.md) | IPv4/IPv6 CIDR |
| [R78-消息轨迹](docs/rounds/R78-message-trace.md) | send/pull 轨迹 |
| [R79-事务轨迹](docs/rounds/R79-tx-trace.md) | prepare/commit/rollback |
| [R80-消费吞吐](docs/rounds/R80-consumer-throughput.md) | 11,130 TPS |
| [R81-GroupCommit](docs/rounds/R81-group-commit.md) | 4,155（负结果） |
| [R82-CQ单次写](docs/rounds/R82-cq-single-write.md) | 3 写合 1 |
| [R83-Retention恢复](docs/rounds/R83-retention-crash.md) | kill 后 400/400 |
| [R84-CommitLog字节](docs/rounds/R84-commitlog-metric.md) | 3120B/15 条 |
| [R85-全量回归](docs/rounds/R85-regression.md) | 7 类场景通过 |
| [R86-CommitLog分段](docs/rounds/R86-commitlog-segments.md) | 15 段/重启 15/15 |
| [R87-200k压力](docs/rounds/R87-stress-retention.md) | 丢弃 196k/保留 4k |
| [R88-CommitLog回收](docs/rounds/R88-commitlog-trim.md) | 84MB→16.3MB |
| [R89-回收后写入](docs/rounds/R89-post-trim-append.md) | offset 接续 |
| [R90-双副本保留](docs/rounds/R90-replication-retention.md) | 均 4,000/4,000 |
| [R91-物理偏移修复](docs/rounds/R91-physical-offset-fix.md) | 复制中 trim 通过 |
| [R92-1M压力](docs/rounds/R92-million-stress.md) | 4,572 TPS/16 失败 |
| [R93-CQ非对齐重写](docs/rounds/R93-cq-unaligned-rewrite.md) | 0 次 repair |
| [R94-1M复测](docs/rounds/R94-million-retest.md) | 8,438 TPS/0 失败 |
| [R95-Quorum复制](docs/rounds/R95-quorum-replication.md) | 三副本一致 |
| [R96-自动提升](docs/rounds/R96-auto-failover.md) | 提升后 110 条 |
| [R97-旧主Fence](docs/rounds/R97-fence-old-master.md) | read_only=true |
| [R98-双分片回归](docs/rounds/R98-final-functional.md) | 7 类场景通过 |
| [R99-最终报告](docs/rounds/R99-final-report.md) | 功能 RC，未达 1.0 |
| [R100-SDK边界](docs/rounds/R100-sdk-edge-modes.md) | 8 类通过；SQL92 Pull 时序 |
| [R101-定时重启](docs/rounds/R101-startdeliver-restart.md) | 恢复后 1/1 |
| [R102-半事务重启](docs/rounds/R102-tx-half-restart.md) | 提交后 visible=1 |
| [R103-超时回滚](docs/rounds/R103-tx-timeout-restart.md) | pending 0 |
| [R104-交付冻结](docs/rounds/R104-delivery-freeze.md) | v0.9.0-rc.1 |
| [R105-分发包](docs/rounds/R105-dist-package.md) | 2.83MB zip |
| [R106-分发冒烟](docs/rounds/R106-dist-smoke.md) | 包内二进制通过 |
| [R107-运维手册](docs/rounds/R107-runbook.md) | 端口/HA/排障 |
| [R108-容器差距](docs/rounds/R108-container-gap.md) | 无运行时；YAML 通过 |
| [R109-1.0差距](docs/rounds/R109-gap-review.md) | 10 项量化 |
| [R110-一致性复核](docs/rounds/R110-final-consistency.md) | 包含全部文档 |
| [R111-交付索引](docs/rounds/R111-delivery-index.md) | 交付物索引 |
| [R112-迭代收口](docs/rounds/R112-iteration-close.md) | 160/160 结论 |
| [R113-原生基线](docs/rounds/R113-native-baseline.md) | 同机 15,465 TPS |
| [R114-无保留1M](docs/rounds/R114-no-retention-1m.md) | 4,073/32 失败 |
| [R115-跳过复制编码](docs/rounds/R115-replica-skip.md) | 4,481/0 失败 |
| [R116-Retention调优](docs/rounds/R116-retention-tuning.md) | 500/1s 最佳 |
| [R117-容器清单修复](docs/rounds/R117-compose-k8s-fix.md) | 端口/peer ID |
| [R118-mqadmin兼容](docs/rounds/R118-mqadmin-202-203.md) | topicStatus 可用 |
| [R119-消费管理](docs/rounds/R119-consumer-admin.md) | progress/connection |
| [R120-连接字段](docs/rounds/R120-consumer-connection-fields.md) | 订阅/类型完整 |
| [R121-真实地址](docs/rounds/R121-consumer-address.md) | clientAddr 真实 |
| [R122-CQ段调优](docs/rounds/R122-cq-segment-tuning.md) | 125 条失败 |
| [R123-topicList](docs/rounds/R123-topic-list.md) | 真实 topic |
| [R124-updateTopic](docs/rounds/R124-update-topic.md) | 创建空 topic |
| [R125-deleteTopic](docs/rounds/R125-delete-topic.md) | broker+namesrv 删除 |
| [R126-订阅组列表](docs/rounds/R126-subscription-groups.md) | 201 返回组 |
| [R127-订阅组CRUD](docs/rounds/R127-subscription-group-crud.md) | 200/207 |
| [R128-元数据持久化](docs/rounds/R128-admin-meta-persistence.md) | 重启恢复 |
| [R129-管理后回归](docs/rounds/R129-admin-regression.md) | 7 类+admin 通过 |
| [R130-轨迹持久化](docs/rounds/R130-trace-persistence.md) | JSONL 重启可查 |
| [R131-producer连接](docs/rounds/R131-producer-connection.md) | 204 真实地址 |
| [R132-SDK矩阵](docs/rounds/R132-sdk-matrix.md) | 12 类通过 |
| [R133-traces接口](docs/rounds/R133-traces-api.md) | topic/limit 查询 |
| [R134-验收刷新](docs/rounds/R134-final-acceptance-refresh.md) | 报告至 R133 |
| [R135-交付说明](docs/rounds/R135-release-notes.md) | CHANGELOG/说明 |
| [R136-分发包验证](docs/rounds/R136-distcheck.md) | 解压即跑 |
| [R137-轨迹轮转](docs/rounds/R137-trace-rotation.md) | max-bytes |
| [R138-一致性检查](docs/rounds/R138-release-consistency.md) | check-docs.ps1 |
| [R139-轨迹异步](docs/rounds/R139-trace-async.md) | 采样/后台线程 |
| [R141-容器实测](docs/rounds/R141-containers.md) | Compose/K8s |
| [R142-容器重启](docs/rounds/R142-container-restart.md) | 消息不丢 |
| [R143-K8s探针](docs/rounds/R143-k8s-probes.md) | 探针/终止 |
| [R144-K8s TC](docs/rounds/R144-k8s-tc-leader.md) | leader=2 |
| [R145-K8s PVC](docs/rounds/R145-k8s-broker-pvc.md) | 重建 15/15 |
| [R146-容器矩阵](docs/rounds/R146-container-sdk-matrix.md) | 14 类通过 |
| [R147-完整Compose](docs/rounds/R147-full-compose.md) | MQ/RocketMQ/Prom |
| [R148-ACL组](docs/rounds/R148-acl-group.md) | topic+group |
| [R149-健康免鉴权](docs/rounds/R149-health-auth.md) | 探针可用 |
| [R150-batch128](docs/rounds/R150-batch128.md) | 30,860 msg/s |
| [R151-batch256](docs/rounds/R151-batch256.md) | 37,095 峰值 |
| [R152-交付冻结](docs/rounds/R152-delivery-freeze.md) | RC 冻结 |
| [R153-1.0计划](docs/22-1.0剩余工作计划.md) | 剩余工作 |
| [R154-交付交接](docs/23-交付交接.md) | 接手说明 |
| [R155-SSD负结果](docs/rounds/R155-ssd-negative.md) | 12–18k |
| [R156-批量合并负结果](docs/rounds/R156-batch-merge-negative.md) | 31–33k |
| [R157-TLS](docs/rounds/R157-tls.md) | 发送/消费通过 |
| [R158-mTLS](docs/rounds/R158-mtls.md) | 服务端校验 |
| [R159-轨迹开关](docs/rounds/R159-trace-toggle.md) | trace-enabled |
| [R160-Java mTLS](docs/rounds/R160-java-mtls.md) | 收发通过 |
| [R161-gRPC](docs/rounds/R161-grpc.md) | Health/Stats |
| [R162-gRPC TLS](docs/rounds/R162-grpc-tls.md) | TLS/mTLS |
| [R163-Raft 租约](docs/rounds/R163-raft-lease.md) | 选主/故障切换 |
| [R164-租约路由](docs/rounds/R164-lease-route.md) | 自动切路由 |
| [R165-容器镜像](docs/rounds/R165-container-image.md) | gRPC mTLS |
| [R166-镜像 SDK](docs/rounds/R166-image-sdk.md) | 7 场景 |
| [R167-完整矩阵](docs/rounds/R167-image-matrix.md) | 14/14 |
| [R168-Inbox](docs/rounds/R168-inbox-container.md) | 15/15 |
| [R169-Grafana](docs/rounds/R169-grafana.md) | 仪表盘 |
| [R170-gRPC TxStatus](docs/rounds/R170-grpc-txstatus.md) | CLI |
| [R171-K8s 双节点](docs/rounds/R171-k8s-multinode.md) | TC 跨节点 |
| [R172-集群内 SDK](docs/rounds/R172-k8s-incluster-sdk.md) | 收发/批量/事务 |
| [R173-RC 验收](docs/rounds/R173-rc-acceptance.md) | RC 关闭 |
| [R175-mq-raft 原型](docs/rounds/R175-mq-raft-prototype.md) | 3 节点日志复制 |
| [R176-broker Raft SEND](docs/rounds/R176-broker-raft-send.md) | 单节点 SEND/Pull |
| [R177-三 broker Raft](docs/rounds/R177-raft-three-broker.md) | 选主/切换 |
| [R178-Raft 自动路由](docs/rounds/R178-raft-auto-route.md) | 自动切路由 |
| [R179-Raft BATCH](docs/rounds/R179-raft-batch.md) | 批量接入 |
| [R180-Raft 追平](docs/rounds/R180-raft-rejoin.md) | follower 重启 |
| [R181-Raft 持久化](docs/rounds/R181-raft-disk-log.md) | 日志落盘 |
| [R182-全集群重启](docs/rounds/R182-raft-full-restart.md) | 恢复/续写 |
| [R183-多数派丢失](docs/rounds/R183-raft-quorum-loss.md) | 写失败/恢复 |
| [R184-K8s 分区](docs/rounds/R184-k8s-partition-netns.md) | pod netns |
| [R186-Raft 批量单条](docs/rounds/R186-raft-batch-single.md) | ~1.9k msg/s |
| [R187-Raft 延时](docs/rounds/R187-raft-delay.md) | 延时投递 |
| [R188-三副本延时](docs/rounds/R188-raft-delay-3node.md) | 3/3 一致 |
| [R190-Raft 事务](docs/rounds/R190-raft-tx.md) | half/commit |
| [R191-三副本事务](docs/rounds/R191-raft-tx-3node.md) | 3/3 一致 |
| [R192-Raft 快照](docs/rounds/R192-raft-snapshot.md) | 快照持久化 |
| [R193-Raft 压缩](docs/rounds/R193-raft-compaction.md) | 日志压缩 |
| [R194-事务 Raft-first](docs/rounds/R194-raft-tx-ordering.md) | 提交顺序 |
| [R195-1M 长跑](docs/rounds/R195-load-1m.md) | 1.25M/0 失败 |
| [R196-事务 leader 崩溃](docs/rounds/R196-raft-tx-leader-crash.md) | half 回滚/续写 |
| [R197-Raft 20 万](docs/rounds/R197-raft-load-200k.md) | 206k/0 失败 |
| [R198-三副本长跑](docs/rounds/R198-raft-3node-load.md) | 138k 一致/有超时 |
| [R199-1.0 Raft 验收](docs/rounds/R199-1.0-raft-acceptance.md) | 生产化验收 |
| [R200-GitHub/batch64](docs/rounds/R200-github-sync-batch64.md) | 同步/负结果 |
| [R201-批量 apply](docs/rounds/R201-batch-apply.md) | 三副本 0 失败 |
| [R202-三副本 240s](docs/rounds/R202-raft-3node-240s.md) | 444k/12 超时 |
| [R203-batch128](docs/rounds/R203-batch128-negative.md) | 负结果 |
| [R204-并发 4](docs/rounds/R204-concurrency-4.md) | 0 失败 |
| [R205-快照阈值](docs/rounds/R205-snapshot-threshold.md) | 4 超时 |
| [R206-CQ 缓冲](docs/rounds/R206-cq-buffer-negative.md) | 负结果 |
| [R207-非 Raft 对照](docs/rounds/R207-nonraft-control.md) | 尾段也超时 |
| [R208-有界快照](docs/rounds/R208-bounded-snapshot.md) | 尾部 1000 |
| [R209-gRPC 示例](docs/rounds/R209-grpc-client-example.md) | Health/Stats/Tx |
| [R210-4 broker/日志格式](docs/rounds/R210-4broker-disk-format.md) | bincode/迁移 |
| [R211-重复事务提交](docs/rounds/R211-tx-dup-commit.md) | 幂等 |
| [R212-SQL92 Pull](docs/rounds/R212-sql92-pull.md) | 首心跳 |
| [R213-单节点 1.94M](docs/rounds/R213-single-raft-1m.md) | 350s |
| [R214-长连接负结果](docs/rounds/R214-raft-conn-negative.md) | 回退 |
| [R215-心跳调优负结果](docs/rounds/R215-raft-heartbeat-negative.md) | 回退 |
| [R216-linger 重加入](docs/rounds/R216-raft-linger-rejoin.md) | 4 节点恢复 |
| [R217-重启去重](docs/rounds/R217-reopen-dedup.md) | 基础通过 |
| [R218-applied 水位](docs/rounds/R218-applied-watermark.md) | 4 节点一致 |
| [R219-batch512](docs/rounds/R219-batch512-negative.md) | 负结果 |
| [R220-2 broker](docs/rounds/R220-2broker.md) | quorum 2 |
| [R221-1M ENOSPC](docs/rounds/R221-1m-enospc.md) | 无效 |
| [R222-三副本 1.65M](docs/rounds/R222-3rep-1m.md) | 900s |
| [R223-CommitLog 精确压缩](docs/rounds/R223-commitlog-exact.md) | 离线 |
| [R224-完整快照](docs/rounds/R224-full-snapshot.md) | 全量模式 |
| [R225-K8s 三 broker](docs/rounds/R225-k8s-3broker.md) | 15/15 |
| [R226-在线压缩](docs/rounds/R226-online-compaction.md) | /compact |
| [R227-动态加节点](docs/rounds/R227-dynamic-add-node.md) | /raft/add |
| [R228-动态追平](docs/rounds/R228-dynamic-add-verified.md) | 4 副本一致 |
| [R229-K8s R228](docs/rounds/R229-k8s-r228.md) | 0 失败 |
| [R230-K8s 300s](docs/rounds/R230-k8s-300s.md) | 控制面瓶颈 |
| [R231-300s 尾段](docs/rounds/R231-k8s-300s-tail.md) | 160k/128 超时 |
| [R232-写转发](docs/rounds/R232-write-forwarding.md) | 任意节点可写 |
| [R233-K8s 300s](docs/rounds/R233-k8s-forward-300s.md) | 226k/114 超时 |
| [R234-8 线程](docs/rounds/R234-k8s-8threads.md) | 负结果 |
| [R235-性能热点](docs/rounds/R235-perf-hotspots.md) | applied/RPC/encode |
| [R236-轨迹分页](docs/rounds/R236-trace-pagination.md) | from/to/offset |
| [R237-TLS 轮换](docs/rounds/R237-tls-reload.md) | 热加载 |
| [R238-5.3.4 SDK](docs/rounds/R238-sdk534.md) | 15/15 |
| [R239-Docker/Grafana](docs/rounds/R239-docker-grafana.md) | 15/15 + UI |
| [R240-group 压缩](docs/rounds/R240-group-writer-compact.md) | writer 路径 |
| [R241-K8s 4 broker](docs/rounds/R241-k8s-4broker.md) | 15/15 四副本 |
| [R242-leader 切换](docs/rounds/R242-k8s-leader-failover.md) | 30 条四副本 |
| [R243-网络延迟](docs/rounds/R243-k8s-network-delay.md) | 100ms/15/15 |
| [R244-丢包/分区](docs/rounds/R244-k8s-partition.md) | 75 条四副本 |
| [R245-状态化快照](docs/rounds/R245-stateful-snapshot.md) | /snapshot |
| [R246-gRPC TLS](docs/rounds/R246-grpc-tls-reload.md) | 热轮换 |
| [R247-base+delta](docs/rounds/R247-base-delta-snapshot.md) | 增量快照 |
| [R248-多节点尝试](docs/rounds/R248-k8s-multinode-attempt.md) | 未通过 |
| [R249-4 节点通过](docs/rounds/R249-k8s-multinode.md) | 15/15 四副本 |
| [R250-4 节点性能](docs/rounds/R250-k8s-4node-perf.md) | MPS 35–170 |
| [R251-Kiri 全链路](docs/rounds/R251-kiri-full-link.md) | 60s 0 失败 |
| [R252-参数调优](docs/rounds/R252-full-link-tuning.md) | 2P/4C 489k |
| [R253-K3s 全链路](docs/rounds/R253-k3s-full-link.md) | 27.6k/60s |
| [R254-bincode RPC](docs/rounds/R254-bincode-rpc.md) | p99 791ms |
| [R255-RPC A/B](docs/rounds/R255-rpc-ab.md) | bincode 胜出 |
| [R256-bincode 300s](docs/rounds/R256-clean-bincode-300s.md) | p99 2.75s |
| [R257-命令编码](docs/rounds/R257-command-encoding.md) | p99 549ms |
| [R258-批量等待](docs/rounds/R258-batch-wait.md) | p50 145ms |
| [R259-日志优化](docs/rounds/R259-log-optimization.md) | p99 3.67s |
| [R260-批量追加](docs/rounds/R260-batch-commitlog.md) | 415k/300s |
| [R261-元数据优化](docs/rounds/R261-meta-optimization.md) | 减少克隆 |
| [R262-日志默认](docs/rounds/R262-default-log-filter.md) | 541k/300s |
| [R263-CQ 批量](docs/rounds/R263-cq-batch.md) | 557k/300s |
| [R264-日志快路径](docs/rounds/R264-disk-log-fast-path.md) | 减少排序 |
| [R265-GroupCommit](docs/rounds/R265-group-commit.md) | p99 1.26s |
| [R266-inflight 上限](docs/rounds/R266-inflight-limit.md) | SYSTEM_BUSY 保护 |
| [R267-inflight 验证](docs/rounds/R267-inflight-verification.md) | p99 1.04s |
| [R268-600s 长稳](docs/rounds/R268-600s-soak.md) | 606k/600s |
| [R269-600s 背压](docs/rounds/R269-backpressure-600s.md) | p99 3.29s |
| [R270-batch128](docs/rounds/R270-batch128.md) | 0 失败 |
| [R271-2C8G 受阻](docs/rounds/R271-2c8g-blocked.md) | 环境阻塞 |
| [R272-2C8G 结果](docs/rounds/R272-2c8g-results.md) | 333k/300s |
| [R273-4C10G](docs/rounds/R273-4c10g-results.md) | 436k/300s |
| [R274-IndexFile](docs/rounds/R274-indexfile-core.md) | 420MB 结构 |
| [R275-IndexFile 接入](docs/rounds/R275-indexfile-broker.md) | Key/时间查询 |
| [R276-刷盘模式](docs/rounds/R276-flush-mode.md) | sync/async |
| [R277-IndexFile mmap](docs/rounds/R277-indexfile-mmap.md) | 内存映射 |
| [R278-布局默认值](docs/rounds/R278-layout-defaults.md) | 1GB/30 万 |
| [R279-广播消费](docs/rounds/R279-broadcast.md) | Broker 模型识别 |
| [R280-广播 E2E](docs/rounds/R280-broadcast-e2e.md) | 20/20 双消费者 |
| [R281-事务 Op](docs/rounds/R281-tx-op-log.md) | Op 持久化 |
| [R282-Half Topic](docs/rounds/R282-half-internal-topic.md) | 内部 Topic 写入 |
| [R283-Op Topic](docs/rounds/R283-op-topic.md) | Op Topic CQ |
| [R284-事务 checkpoint](docs/rounds/R284-tx-checkpoint.md) | op_done 过滤 |
| [R285-Half 属性](docs/rounds/R285-half-attrs.md) | 原地址属性 |
| [R286-Op checkpoint](docs/rounds/R286-op-topic-checkpoint.md) | 从 Op CQ 恢复 |
| [R287-CommitLog mmap](docs/rounds/R287-commitlog-mmap-read.md) | 读路径映射 |
| [R288-CQ mmap 回退](docs/rounds/R288-cq-mmap-negative.md) | 负结果 |
| [R289-CQ repair](docs/rounds/R289-cq-repair-lifecycle.md) | 修复生命周期 |
| [R290-CQ mmap](docs/rounds/R290-cq-mmap.md) | 读路径映射 |
| [R291-事务参数](docs/rounds/R291-tx-defaults.md) | 60s/4h/15 |
| [R292-2C8G 600s](docs/rounds/R292-2c8g-600s.md) | 353k/600s |
| [R293-事务管理](docs/rounds/R293-tx-admin-filter.md) | pending/op limit |
| [R294-实施状态](docs/research/rocketmq-implementation-status.md) | 完成/剩余清单 |
| [R295-4C10G 600s](docs/rounds/R295-4c10g-600s-contended.md) | 受干扰 |
| [R296-CQ 20 位](docs/rounds/R296-cq-20digit.md) | 文件名对齐 |
| [R297-Index 去重](docs/rounds/R297-index-time-dedup.md) | 时间查询 |
| [R298-压测脚本](docs/rounds/R298-kiri-bench-script.md) | ready 等待 |
| [R299-事务指标](docs/rounds/R299-stats-and-commitlog-dir-revert.md) | stats/回退 |
| [R300-Index 分页](docs/rounds/R300-index-query-pagination.md) | offset/limit |
| [R301-日志目录](docs/rounds/R301-secondary-log-dirs.md) | 二级日志 |
| [R302-主日志目录](docs/rounds/R302-main-commitlog-dirs.md) | 主 CommitLog |
| [R303-布局迁移](docs/rounds/R303-commitlog-migration.md) | 旧布局 |
| [R304-CQ 迁移](docs/rounds/R304-cq-migration.md) | 旧 CQ |
| [R305-gRPC 查询](docs/rounds/R305-grpc-index-query.md) | IndexQuery |
| [R306-gRPC 收发](docs/rounds/R306-grpc-send-pull.md) | Send/Pull |
| [R307-mq-proxy](docs/rounds/R307-mq-proxy.md) | 独立进程 |
| [R308-Proxy E2E](docs/rounds/R308-proxy-e2e.md) | 转发往返 |
| [R309-Trace Topic](docs/rounds/R309-trace-topic.md) | 系统 Trace |
| [R310-SQL92 矩阵](docs/rounds/R310-sql92-matrix.md) | 类型比较 |
| [R311-Controller](docs/rounds/R311-controller-admin.md) | 状态/Fence |
| [R312-Controller 状态](docs/rounds/R312-controller-state.md) | SyncStateSet |
| [R313-Index 哈希](docs/rounds/R313-index-hash.md) | UtilAll.hash |
| [R314-Store 微基准](docs/rounds/R314-store-microbench.md) | mq-bench |
| [R315-4C10G 基线](docs/rounds/R315-4c10g-baseline.md) | 60s/300s |
| [R316-4C10G 600s](docs/rounds/R316-4c10g-600s-degraded.md) | 负结果 |
| [R317-Raft 超时](docs/rounds/R317-raft-timeouts.md) | 500/1500/3000 |
| [R318-压测诊断](docs/rounds/R318-kiri-bench-readiness.md) | 镜像/日志 |
| [R319-Raft RPC](docs/rounds/R319-raft-rpc-timeout.md) | 超时/NODELAY |
| [R320-Raft 连接](docs/rounds/R320-raft-per-rpc-conn.md) | 每 RPC 建连 |
| [R321-修复后基准](docs/rounds/R321-raft-fix-bench.md) | 60s/300s |
| [R322-Forward 重试](docs/rounds/R322-forward-retry.md) | 选举窗口 |
| [R323-Raft 状态](docs/rounds/R323-raft-state-diagnostic.md) | 诊断/退化 |
| [R324-Raft 有界](docs/rounds/R324-raft-bounded-messages.md) | 50k 上限 |
| [R325-有界后基准](docs/rounds/R325-bounded-raft-bench.md) | 60/300/600s |
| [R326-周期快照](docs/rounds/R326-raft-periodic-snapshot.md) | 30s |
| [R327-快照可选](docs/rounds/R327-raft-snapshot-optin.md) | 环境变量 |
| [R328-快照 600s](docs/rounds/R328-snapshot-600s.md) | 884k |
| [R329-快照默认](docs/rounds/R329-snapshot-default.md) | CLI 30s |
| [R330-构建回退](docs/rounds/R330-build-fallback.md) | legacy builder |
| [R331-路由跟随](docs/rounds/R331-route-follows-leader.md) | leader 重发 |
| [R332-快照阈值](docs/rounds/R332-snapshot-threshold.md) | 100k |
| [R333-选举超时](docs/rounds/R333-election-timeouts.md) | 5/10s |
| [R334-Kiri 恢复](docs/rounds/R334-kiri-restore.md) | MSI 重装 |
| [R335-构建阻塞](docs/rounds/R335-kiri-build-blocked.md) | docker CLI/VM |
| [R336-恢复后基准](docs/rounds/R336-kiri-restored-bench.md) | 462k/701k |
| [R337-600s add-host](docs/rounds/R337-600s-addhost.md) | 1.286M |
| [R338-Controller Elect](docs/rounds/R338-controller-elect.md) | elect/sync |
| [R339-Controller 心跳](docs/rounds/R339-controller-heartbeat.md) | 存活选举 |
| [R340-集中 Controller](docs/rounds/R340-central-controller.md) | Namesrv + 自动心跳 |
| [R341-心跳地址](docs/rounds/R341-heartbeat-address.md) | advertise 修正 |
| [R342-自动选主](docs/rounds/R342-controller-auto-elect.md) | 心跳触发 |
| [R343-Fence 下发](docs/rounds/R343-controller-fence.md) | read_only |
| [R344-Controller BrokerId](docs/rounds/R344-controller-broker-id.md) | get/apply |
| [R345-Broker 自动 ID](docs/rounds/R345-broker-auto-id.md) | 0/1/2 |
| [R346-QUERY_MESSAGE](docs/rounds/R346-query-message.md) | 按 Key 查询 |
| [R347-时间过滤](docs/rounds/R347-query-time-filter.md) | begin/end |
| [R348-Java QUERY](docs/rounds/R348-query-message-java.md) | count=1 |
| [R349-时间查询负结果](docs/rounds/R349-query-time-negative.md) | CODE 208 |
| [R350-时间查询定位](docs/rounds/R350-query-time-diagnosis.md) | Broker count=3 |
| [R351-QUERY 响应解析](docs/rounds/R351-query-response-parse.md) | code=0/body |
| [R352-QUERY 0/588B](docs/rounds/R352-query-response-code0.md) | 仍 208 |
| [R353-时间查询队列扫描](docs/rounds/R353-query-time-scan.md) | 裸调用解码3 |
| [R354-逐 Broker 查询](docs/rounds/R354-query-brokers-ok.md) | 3/3 code=0 |
| [R355-Admin 过滤](docs/rounds/R355-query-admin-filter.md) | 客户端的 Key 过滤 |
| [R356-Index 时间二分](docs/rounds/R356-index-time-binary.md) | O(logN) |
| [R357-Controller 对齐 Leader](docs/rounds/R357-controller-raft-leader.md) | leaders 标志 |
| [R358-Controller fsync](docs/rounds/R358-controller-fsync.md) | 落盘 |
| [R359-Controller 时序](docs/rounds/R359-controller-timing.md) | 心跳/TTL |
| [R360-CQ mmap 写入](docs/rounds/R360-cq-mmap-write.md) | 已回退 |
| [R361-CQ mmap 回退](docs/rounds/R361-cq-mmap-revert.md) | 62k→回退 |
| [R362-QUERY 索引时间](docs/rounds/R362-query-index-time.md) | 真实值 |
| [R363-DLedger 形状](docs/rounds/R363-controller-dledger-shape.md) | register/sync |
| [R364-ClusterInfo](docs/rounds/R364-cluster-info.md) | code 106 |
| [R365-Broker 名称](docs/rounds/R365-broker-name-config.md) | --cluster |
| [R366-600s](docs/rounds/R366-600s-controller.md) | 512k |
| [R367-性能波动](docs/rounds/R367-perf-variance.md) | 109k/60s |
| [R368-去 fsync](docs/rounds/R368-controller-fsync-perf.md) | 310k/60s |
| [R369-心跳写盘](docs/rounds/R369-controller-heartbeat-cost.md) | 条件保存 |
| [R373-心跳 30s](docs/rounds/R373-heartbeat-30s.md) | 607k/300s |
| [R374-600s](docs/rounds/R374-600s-30s.md) | 380k/221MB |
| [R375-purge 负结果](docs/rounds/R375-purge-batch-negative.md) | 272MB/回退 |
| [R376-快照阈值修复](docs/rounds/R376-snapshot-threshold-fix.md) | 1.2MB 快照 |
| [R378-重启要求](docs/rounds/R378-restart-required.md) | 430k/300s |
| [R379-600s](docs/rounds/R379-600s-restart.md) | 595k/131MB |
| [R380-基准脚本](docs/rounds/R380-bench-script.md) | 61k/20s |
| [R381-Trace 分页](docs/rounds/R381-trace-pagination-test.md) | from/to/offset |
| [R382-事务重启](docs/rounds/R382-half-commit-reopen.md) | 不重复 |
| [R383-精确回收](docs/rounds/R383-partial-trim.md) | 单段 trim |
| [R384-多段首段回收](docs/rounds/R384-multi-segment-trim.md) | 首段 trim |
| [R385-第二段回收](docs/rounds/R385-second-segment-trim.md) | modern |
| [R386-legacy 回收](docs/rounds/R386-legacy-second-trim.md) | .N |
| [R387-任意段回收](docs/rounds/R387-any-segment-trim.md) | 通用 |
| [R388-legacy 任意段](docs/rounds/R388-legacy-any-trim.md) | 测试 |
| [R389-trim 清理](docs/rounds/R389-trim-cleanup.md) | 删除旧分支 |
| [R390-RegisterCode](docs/rounds/R390-register-code.md) | 所有权校验 |
| [R391-Broker meta](docs/rounds/R391-broker-meta.md) | 持久身份 |
| [R392-getNextBrokerId](docs/rounds/R392-get-next-broker-id.md) | 首次注册 |
| [R393-ID 重试](docs/rounds/R393-broker-id-retry.md) | 冲突重试 |
| [R394-meta temp](docs/rounds/R394-broker-meta-temp.md) | 两阶段落盘 |
| [R395-meta 实测](docs/rounds/R395-broker-meta-live.md) | 3 broker |
| [R396-压测异常](docs/rounds/R396-broker-meta-bench-negative.md) | 11k/60s |
| [R397-环境退化](docs/rounds/R397-no-controller-regression.md) | 41k/60s |
| [R398-WSL 重启](docs/rounds/R398-wsl-restart.md) | 209–230k |
| [R399-恢复后基准](docs/rounds/R399-restored-300-600s.md) | 873k/895k |
| [R400-快照周期](docs/rounds/R400-snapshot-period.md) | 60s→1.0M |
| [R401-600s 复测](docs/rounds/R401-600s-repeat.md) | 1.14M |
| [R402-1200s](docs/rounds/R402-1200s-degradation.md) | p99 217s |
| [R403-索引上限](docs/rounds/R403-bounded-indexes.md) | 已回退 |
| [R404-上限 A/B](docs/rounds/R404-bounded-index-revert.md) | 680k，回退 |
| [R405-内存画像](docs/rounds/R405-memory-growth-profile.md) | 1.45GB |
| [R406-采样脚本](docs/rounds/R406-memory-sampler.md) | scripts |
| [R407-内存窗口](docs/rounds/R407-memory-window.md) | 已回退 |
| [R408-窗口 A/B](docs/rounds/R408-window-revert.md) | 94k 失败，回退 |
| [R409-DLedger 边界](docs/rounds/R409-dledger-native-protocol.md) | HTTP 等价 |
| [R410-Controller 视图](docs/rounds/R410-controller-view.md) | /controller/view |
| [R411-切换延迟](docs/rounds/R411-controller-view-failover.md) | 90s TTL |
| [R412-10s 心跳](docs/rounds/R412-10s-heartbeat.md) | 689k，回退 |
| [R413-TTL 45s](docs/rounds/R413-ttl45.md) | 切换 45s |
| [R414-1200s](docs/rounds/R414-1200s-ttl45.md) | 1.43M |
| [R415-无快照](docs/rounds/R415-no-snapshot.md) | p99 仍 24s |
| [R416-无 Raft](docs/rounds/R416-no-raft.md) | 4.9M/p99 1s |
| [R417-Raft 路径](docs/rounds/R417-raft-write-path.md) | 批量已 256 |
| [R418-单副本](docs/rounds/R418-single-raft.md) | 635k，不干净 |
| [R419-3×1 组](docs/rounds/R419-3x1-raft.md) | p50 26s，不可用 |
| [R420-心跳字段](docs/rounds/R420-heartbeat-fields.md) | epoch/sync |
| [R421-心跳测试](docs/rounds/R421-heartbeat-test.md) | 140 项 |
| [R422-配置查询](docs/rounds/R422-get-broker-config.md) | code 26 |
| [R423-验收增量](docs/rounds/R423-acceptance-update.md) | R208–R422 |
| [R424-系统主题](docs/rounds/R424-system-topic-list.md) | code 305 |
| [R425-NS 系统主题](docs/rounds/R425-system-topic-ns.md) | code 304 |
| [R426-性能口径](docs/rounds/R426-readme-perf.md) | README |
| [R427-启动解耦](docs/rounds/R427-async-identity.md) | 注册移后台 |
| [R428-就绪实测](docs/rounds/R428-startup-view.md) | 60s |
| [R429-Java smoke](docs/rounds/R429-java-smoke.md) | 15/5 |
| [R430-RPC 压缩](docs/rounds/R430-raft-rpc-lz4.md) | MQB2 |
| [R431-LZ4 opt-in](docs/rounds/R431-lz4-optin.md) | 654k，默认关 |
| [R432-缩容 API](docs/rounds/R432-raft-remove.md) | /raft/remove |
| [R433-4 节点](docs/rounds/R433-4node-expand.md) | 扩容成功/缩容失败 |
| [R434-members](docs/rounds/R434-raft-members.md) | /raft/state |
| [R435-成员诊断](docs/rounds/R435-members-authoritative.md) | 4 节点复测受阻 |
| [R436-建群修复](docs/rounds/R436-init-only-node1.md) | add 成功 |
| [R437-缩容修复](docs/rounds/R437-remove-voters.md) | members 回 3 |
| [R438-缩容重启](docs/rounds/R438-restart-removed-node.md) | 不入组 |
| [R439-initialized](docs/rounds/R439-raft-initialized.md) | 按 voters |
| [R440-4 节点复测](docs/rounds/R440-4node-verify.md) | idle=false |
| [R441-topic 锁缓存](docs/rounds/R441-topic-lock-cache.md) | 待 A/B |
| [R442-环境退化](docs/rounds/R442-env-degraded-again.md) | p50 3.1s |
| [R443-组提交合并](docs/rounds/R443-commitlog-coalesce.md) | 140 项 |
| [R444-CQ 锁](docs/rounds/R444-cq-lock-split.md) | 140 项 |
| [R445-dedup 批量](docs/rounds/R445-dedup-batch.md) | 140 项 |
| [R446-K8s 扩容脚本](docs/rounds/R446-k8s-scale-script.md) | 未实测 |
| [R447-脚本检查](docs/rounds/R447-k8s-script-check.md) | sh -n |
| [R448-优化后 600s](docs/rounds/R448-600s-optimized.md) | 770k |
| [R449-合并关闭](docs/rounds/R449-coalesce-off.md) | 394k |
| [R450-600s 中位](docs/rounds/R450-600s-median.md) | 791k |
| [R451-apply 统计](docs/rounds/R451-apply-stats.md) | /raft/state |
| [R452-apply 实测](docs/rounds/R452-apply-stats-live.md) | 210µs/条 |
| [R453-分段计时](docs/rounds/R453-apply-phase-stats.md) | 4 阶段 |
| [R454-批量索引](docs/rounds/R454-bulk-index.md) | 218k/60s |
| [R455-缺口计时](docs/rounds/R455-index-phase-gap.md) | index_us |
| [R456-分段对账](docs/rounds/R456-phase-accounting.md) | persist 55% |
| [R457-单次 encode](docs/rounds/R457-encode-once.md) | 140 项 |
| [R458-600s 退化](docs/rounds/R458-600s-degraded.md) | 194k |
| [R459-IndexFile 批量](docs/rounds/R459-index-batch-put.md) | 140 项 |
| [R460-冷启动缺页](docs/rounds/R460-cold-index-fault.md) | 8.7s |
| [R461-索引预取](docs/rounds/R461-index-prefault.md) | 103k/20s |
| [R462-索引偏慢](docs/rounds/R462-hot-index-skew.md) | 16.9M |
| [R463-查询统计](docs/rounds/R463-index-query-stats.md) | 140 项 |
| [R464-查询为 0](docs/rounds/R464-query-zero-dedup-spike.md) | 227k/60s |
| [R465-no-index](docs/rounds/R465-no-index-flag.md) | 132k/60s |
| [R466-index 分段](docs/rounds/R466-index-breakdown.md) | 140 项 |
| [R467-index_log 瓶颈](docs/rounds/R467-index-log-bottleneck.md) | 92.7M |
| [R468-no-index-log](docs/rounds/R468-no-index-log.md) | 140 项 |
| [R469-关闭 index_log](docs/rounds/R469-no-index-log-60s.md) | 90k/60s |
| [R470-index_log A/B](docs/rounds/R470-index-log-ab.md) | 无一致收益 |
| [R471-K8s mock](docs/rounds/R471-k8s-script-mock.md) | 通过 |
| [R472-add/remove 测试](docs/rounds/R472-raft-add-remove-test.md) | 140 项 |
| [R473-K8s 3→4 清单](docs/rounds/R473-k8s-3to4-manifest.md) | 未实测 |
| [R474-msg_index 统计](docs/rounds/R474-msg-index-stats.md) | 140 项 |
| [R475-查询结果](docs/rounds/R475-msg-index-query-result.md) | 199k/60s |
| [R476-writer 分段](docs/rounds/R476-writer-phases.md) | 140 项 |
| [R477-group-commit](docs/rounds/R477-group-commit-enabled.md) | 221k/60s |
| [R478-600s](docs/rounds/R478-group-commit-600s.md) | 129k/p99 322s |
| [R479-选主/停顿](docs/rounds/R479-raft-health-stats.md) | 140 项 |
| [R480-600s 健康](docs/rounds/R480-600s-health.md) | 337k/p99 206s |
| [R481-异步 index_log](docs/rounds/R481-async-index-log.md) | 140 项 |
| [R482-异步 A/B](docs/rounds/R482-async-index-log-ab.md) | 写入降 3–7x |
| [R483-有界队列](docs/rounds/R483-bounded-index-log.md) | 140 项 |
| [R484-异步恢复](docs/rounds/R484-async-index-recovery.md) | 回放补齐 |
| [R485-恢复测试](docs/rounds/R485-async-recovery-test.md) | 140 项 |
| [R486-K8s mock replicas](docs/rounds/R486-k8s-mock-replicas.md) | 通过 |
| [R487-队列深度](docs/rounds/R487-index-log-pending.md) | 140 项 |
| [R488-K8s README](docs/rounds/R488-k8s-readme.md) | 重写 |
| [R489-pending 实测](docs/rounds/R489-pending-live.md) | 0 |
| [R490-回压测试](docs/rounds/R490-backpressure-test.md) | 140 项 |
| [R491-writer 等待](docs/rounds/R491-writer-wait.md) | 140 项 |
| [R492-recv 实测](docs/rounds/R492-writer-recv.md) | 25.8M |
| [R493-kubectl dry-run](docs/rounds/R493-kubectl-dry-run.md) | 无集群 |
| [R494-docs/28 重写](docs/rounds/R494-doc28-rewrite.md) | 状态更新 |
| [R495-kubeconform](docs/rounds/R495-kubeconform.md) | 33/33 |
| [R496-kind 扩缩容](docs/rounds/R496-kind-scale.md) | 3→4→3 |
| [R497-kind FullLink](docs/rounds/R497-kind-fulllink.md) | 20s 冒烟 |
| [R498-重建落后](docs/rounds/R498-kind-broker-restart-lag.md) | 1000 vs 1280 |
| [R499-写锁](docs/rounds/R499-disk-write-lock.md) | 修复写交错 |
| [R500-peers 修正](docs/rounds/R500-raft3-peers.md) | 1–3 |
| [R501-文件锁](docs/rounds/R501-raft-file-lock.md) | 单写者 |
| [R502-锁测试](docs/rounds/R502-file-lock-test.md) | 140 项 |
| [R503-kind 复验受阻](docs/rounds/R503-kind-retry-blocked.md) | 零发送 |
| [R504-重启 panic](docs/rounds/R504-persist-restart-panic.md) | 49 skip |
| [R505-bincode 根因](docs/rounds/R505-bincode-tag-rootcause.md) | 140 项 |
| [R506-快照回放](docs/rounds/R506-snapshot-replay-gap.md) | 1000 vs 50k |
| [R507-重启写入](docs/rounds/R507-restart-write-recovery.md) | 8680 |
| [R508-membership 重试](docs/rounds/R508-membership-retry.md) | 140 项 |
| [R509-重启文档](docs/rounds/R509-raft-restart-notes.md) | 140 项 |
| [R510-total_messages](docs/rounds/R510-total-messages.md) | 140 项 |
| [R511-保留日志](docs/rounds/R511-keep-raft-log.md) | 140 项 |
| [R512-复验未修复](docs/rounds/R512-r511-not-enough.md) | 27392 vs 54272 |
| [R513-快照 total](docs/rounds/R513-snapshot-total.md) | 140 项 |
| [R514-body total](docs/rounds/R514-snapshot-body-total.md) | 140 项 |
| [R515-差距 256](docs/rounds/R515-total-close.md) | 29696 vs 29440 |
| [R516-快照状态锁](docs/rounds/R516-snapshot-lock.md) | 140 项 |
| [R517-复验失败](docs/rounds/R517-r516-verify-failed.md) | 6656 vs 31232 |
| [R518-applied total](docs/rounds/R518-applied-total.md) | 140 项 |
| [R519-applied 顺序](docs/rounds/R519-applied-order.md) | 140 项 |
| [R520-重启验证](docs/rounds/R520-restart-total-verified.md) | 75776 一致 |
| [R521-applied 无节流](docs/rounds/R521-applied-no-throttle.md) | 140 项 |
| [R522-三次重启](docs/rounds/R522-three-restarts.md) | 69120 稳定 |
| [R523-吞吐观察](docs/rounds/R523-throughput-observation.md) | 49664/20s |
| [R524-三次基准](docs/rounds/R524-benchmark-three-runs.md) | 206848/60s |
| [R525-Raft 超时](docs/rounds/R525-raft-timing-env.md) | 140 项 |
| [R526-15s 选举](docs/rounds/R526-election-15s.md) | changes=1 |
| [R527-600s 退化](docs/rounds/R527-600s-degraded.md) | p99 301s |
| [R528-合并封顶](docs/rounds/R528-coalesce-cap.md) | 4096 条 |
| [R529-600s 复测](docs/rounds/R529-coalesce-600s.md) | p99 19s |
| [R530-合并可配](docs/rounds/R530-coalesce-env.md) | 140 项 |
| [R531-R100 里程碑](docs/rounds/R531-milestone-100.md) | 140 项 |
| [R532-cap 对比无效](docs/rounds/R532-cap-test-invalid.md) | load 3.85 |
| [R533-规划刷新](docs/rounds/R533-doc28-refresh.md) | 140 项 |
| [R534-优雅关闭](docs/rounds/R534-graceful-shutdown.md) | 140 项 |
| [R535-关闭验证](docs/rounds/R535-graceful-verified.md) | 75008 一致 |
| [R536-发送等待可关](docs/rounds/R536-send-wait-toggle.md) | 140 项 |
| [R537-nowait 600s](docs/rounds/R537-nowait-600s.md) | 615680 |
| [R538-快照间隔](docs/rounds/R538-snapshot-interval-600s.md) | p99 70s |
| [R539-RPC 超时](docs/rounds/R539-rpc-timeout.md) | 5s |
| [R540-RPC 复测](docs/rounds/R540-rpc-timeout-retest.md) | failed -11% |
| [R541-RPC 分析](docs/rounds/R541-raft-rpc-analysis.md) | 短连接 |
| [R542-RPC 分段计时](docs/rounds/R542-rpc-timing-metrics.md) | 140 项 |
| [R543-Append 封顶](docs/rounds/R543-max-payload-entries.md) | 64 entry |
| [R544-60s 提升](docs/rounds/R544-append-cap-60s.md) | +22% |
| [R545-Append 调优](docs/rounds/R545-append-cap-tune.md) | 默认 32 |
| [R546-32 的 600s](docs/rounds/R546-append32-600s.md) | p99 133s |
| [R547-异步 index_log](docs/rounds/R547-index-log-async.md) | 114k/197k |
| [R548-异步 600s](docs/rounds/R548-async-600s.md) | 298k/43k |
| [R549-R120 收束](docs/rounds/R549-r120-complete.md) | 140 项 |
| [R557-字段语义](docs/rounds/R557-raft-state-semantics.md) | `docs/31` |
| [R561-1.0 清单](docs/rounds/R561-1.0-checklist.md) | 保留 rc |
| [R571-对标复评](docs/rounds/R571-reevaluation.md) | 环境恢复 + 四审计 + 3 个 P0 修复，144 项 |
| [R572-查询码](docs/rounds/R572-query-codes.md) | 29/32/33 实现，147 项 |
| [R573-位点语义](docs/rounds/R573-pull-offset-moved.md) | 21/minOffset，148 项 |
| [R574-重试与长轮询](docs/rounds/R574-pull-retry-longpoll.md) | 20/15s，150 项 |
| [R575-刷盘语义](docs/rounds/R575-flush-semantics.md) | SYNC 超时/CQ fsync，152 项 |
| [R576-SIGKILL 持久化](docs/rounds/R576-sigkill-durability.md) | 50 条 SYNC 消息不丢，153 项 |
| [R577-NameServer 注册](docs/rounds/R577-namesrv-registry.md) | 多 broker 路由，161 项 |
| [R578-路由持久化](docs/rounds/R578-route-persistence.md) | 重启恢复 + 过期清理，162 项 |
| [R579-topic 路由](docs/rounds/R579-topic-routing.md) | 按 topic 过滤 + 多 namesrv，164 项 |
| [R580-CommitLog 格式](docs/rounds/R580-rocketmq-commitlog-format.md) | 去 MQR1 外层头，166 项 |
| [R581-预分配与段对齐](docs/rounds/R581-commitlog-prealloc.md) | BLANK_MAGIC/轮转/开关，167 项 |
| [R582-CQ 字节偏移命名](docs/rounds/R582-cq-byte-offset-names.md) | CQ 文件名对齐，168 项 |
| [R583-IndexFile header](docs/rounds/R583-index-file-header.md) | 已用槽/秒/迁移，170 项 |
| [R584-Index 目录与空白标记](docs/rounds/R584-index-dir-blank-tail.md) | index/ + BLANK_MAGIC，172 项 |
| [R585-Raft/TC fsync](docs/rounds/R585-raft-fsync.md) | 掉电 RPO 修复，173 项 |
| [R586-快照追赶](docs/rounds/R586-snapshot-transfer.md) | 落后副本追平，174 项 |
| [R587-部署接线](docs/rounds/R587-deploy-wiring.md) | /ready + lease + bash，174 项 |
| [R588-主从位点](docs/rounds/R588-replica-offset-quorum.md) | ack 按位点/增量重放，176 项 |
| [R589-客户端可用化](docs/rounds/R589-client-remoting.md) | 真实发送/拉取，179 项 |
| [R590-客户端真实端到端](docs/rounds/R590-client-e2e.md) | 真 broker 进程验证，180 项 |
| [R591-全链路路由](docs/rounds/R591-route-e2e.md) | namesrv→broker→client，181 项 |
| [R592-客户端重试](docs/rounds/R592-client-retry.md) | 3 次尝试 + 路由刷新，183 项 |
| [R593-重试幂等](docs/rounds/R593-retry-idempotency.md) | 复用 UNIQ_KEY，184 项 |
| [R594-gRPC SendMessage](docs/rounds/R594-grpc-send-message.md) | 5.x 数据面起步，185 项 |
| [R595-gRPC 消费链路](docs/rounds/R595-grpc-receive-ack.md) | Receive+Ack，186 项 |
| [R596-gRPC 路由与保活](docs/rounds/R596-grpc-routing.md) | Route/Assignment/Heartbeat，187 项 |
| [R597-gRPC 不可见时长](docs/rounds/R597-grpc-invisible-duration.md) | 重投控制，188 项 |
| [R598-gRPC 会话与退出](docs/rounds/R598-grpc-telemetry.md) | Telemetry/Termination，189 项 |
| [R599-gRPC 事务消息](docs/rounds/R599-grpc-end-transaction.md) | EndTransaction，190 项 |
| [R600-gRPC Admin](docs/rounds/R600-grpc-admin.md) | 上游 Admin 4/16 RPC，191 项 |
| [R601-订阅与堆积](docs/rounds/R601-grpc-admin-accumulation.md) | 字段号修正 + 6/16 RPC，192 项 |
| [R602-消息诊断与重置](docs/rounds/R602-grpc-admin-query.md) | QueryMessage/ResetGroupOffset，193 项 |
| [R603-动态日志级别](docs/rounds/R603-grpc-change-log-level.md) | ChangeLogLevel（reload），194 项 |
| [R604-客户端连接跟踪](docs/rounds/R604-grpc-client-tracking.md) | 连接/运行信息查询，195 项 |
| [R605-客户端 TTL 与运行快照](docs/rounds/R605-grpc-client-ttl.md) | 过期清理 + 队列表，196 项 |
| [R606-gRPC 死信队列](docs/rounds/R606-grpc-dlq.md) | ForwardToDLQ，197 项 |
| [R607-gRPC 位点三件套](docs/rounds/R607-grpc-offsets.md) | Get/Update/QueryOffset，198 项 |
| [R608-gRPC PullMessage](docs/rounds/R608-grpc-pull-message.md) | 按 offset 流式拉取，199 项 |
| [R609-Admin 补齐](docs/rounds/R609-grpc-admin-complete.md) | 订阅/时间跨度/线程栈/校验，200 项 |
| [R610-数据面补齐](docs/rounds/R610-grpc-recall-lite.md) | 延迟撤回 + lite 订阅，202 项 |
| [R611-gRPC 认证](docs/rounds/R611-grpc-auth.md) | x-mq-authorization 签名校验，205 项 |
| [R612-gRPC 授权](docs/rounds/R612-grpc-authz.md) | topic READ/WRITE ACL，206 项 |
| [R613-Admin 授权](docs/rounds/R613-grpc-admin-authz.md) | 管理密钥 + group 校验，207 项 |
| [R614-ACL 热加载](docs/rounds/R614-grpc-acl-reload.md) | 运行时重载 + Ack 组校验，208 项 |
| [R615-读扩散](docs/rounds/R615-g6-suggest-broker.md) | suggestWhichBrokerId，210 项 |
| [R616-性能基线](docs/rounds/R616-perf-baseline.md) | store + Remoting 基线，210 项 |
| [R617-并发与 sync](docs/rounds/R617-perf-concurrency.md) | 并发/fsync 对比 + 脚本，210 项 |
| [R618-SLAVE 角色](docs/rounds/R618-slave-role.md) | 写拒绝 + 拉取重定向，213 项 |
| [R619-角色配置](docs/rounds/R619-role-cli.md) | 角色/读扩散进 CLI，213 项 |
| [R620-配置文件](docs/rounds/R620-config-file.md) | broker.properties 子集，218 项 |
| [R621-配置扩展](docs/rounds/R621-config-keys.md) | 端口/存储/NameServer/队列数，220 项 |
| [R622-配置身份](docs/rounds/R622-config-identity.md) | brokerName/IP/cluster，222 项 |
| [R623-4.9.8 复核](docs/rounds/R623-4.9.8-audit.md) | G1–G20 证据核对与修正，222 项 |
| [R624-重试退避](docs/rounds/R624-retry-backoff.md) | delayLevel=3+reconsume，224 项 |
| [R625-批量锁](docs/rounds/R625-rebalance-lock.md) | 真实 LOCK_BATCH_MQ，225 项 |
| [R626-重平衡通知](docs/rounds/R626-notify-consumer-ids.md) | NOTIFY_CONSUMER_IDS_CHANGED，226 项 |
| [R627-断连清理](docs/rounds/R627-consumer-disconnect.md) | 断连清理 + 通知，227 项 |
| [R628-断连释放锁](docs/rounds/R628-lock-release-disconnect.md) | 锁随连接释放，228 项 |
| [R629-5.x SDK 冒烟](docs/rounds/R629-sdk-smoke.md) | JDK/Maven 装置 + 强制 TLS 发现，228 项 |
| [R630-SDK send 诊断](docs/rounds/R630-sdk-send-diagnosis.md) | build 成功、send 未达 broker，228 项 |
| [R631-4.9.8 SDK 冒烟](docs/rounds/R631-4.9.8-sdk-smoke.md) | 3 发 3 收 + 路由队列数对齐，228 项 |
| [R632-非法 queueId](docs/rounds/R632-invalid-queue.md) | MESSAGE_ILLEGAL 响应 + 连接保活，229 项 |
| [R633-命令错误响应](docs/rounds/R633-command-errors.md) | 错误统一转响应，230 项 |
| [R634-SDK 冒烟脚本](docs/rounds/R634-sdk-smoke-script.md) | `scripts/sdk-smoke.sh`，230 项 |
| [R635-5.x SDK 通过](docs/rounds/R635-5x-sdk-smoke-pass.md) | Telemetry Settings 回声 + Receive 状态帧，231 项 |
| [R636-Settings/CRC32](docs/rounds/R636-settings-digest.md) | proto 补全 + 服务端 Settings + CRC32，231 项 |
| [R637-长轮询](docs/rounds/R637-grpc-long-polling.md) | ReceiveMessage 挂起至超时/新消息，233 项 |
| [R638-Notify 唤醒](docs/rounds/R638-notify-wakeup.md) | 去 50ms 轮询，233 项 |
| [R639-PushConsumer](docs/rounds/R639-push-consumer-smoke.md) | Push 消费 3/3 + 窗口对齐，233 项 |
| [R640-投递次数/重投](docs/rounds/R640-delivery-attempt-retry.md) | delivery_attempt 递增 + FAILURE 重投，234 项 |
| [R641-DLQ/harness](docs/rounds/R641-dlq-and-flake-fixes.md) | DLQ 转发 + 可见性唤醒 + 启动标记，235 项 |
| [R642-FIFO/DLQ](docs/rounds/R642-fifo-subscription-dlq.md) | FIFO 设置 + 消息组透传 + SDK DLQ，236 项 |
| [R643-FIFO 配置](docs/rounds/R643-fifo-groups-config.md) | FIFO 组接入 CLI/配置文件，237 项 |
| [R644-FIFO 队头](docs/rounds/R644-fifo-head-order.md) | FIFO 不跳过不可见队头，238 项 |
| [R645-Docker 容器](docs/rounds/R645-container-docker.md) | 离线镜像 + SDK 收发，238 项 |
| [R646-k3s 单节点](docs/rounds/R646-k3s-single-node.md) | host-network Pod + SDK 收发，238 项 |
| [R647-RPC 覆盖矩阵](docs/34-5x-RPC覆盖矩阵.md) | 17+16 RPC 与 G1–G20 收官状态，238 项 |
| [R648-topic 管理码](docs/rounds/R648-admin-topic-codes.md) | 4.9.8 21/22/23/224，239 项 |
| [R649-303/321](docs/rounds/R649-admin-303-321.md) | 消费时间跨度/CQ 查询，240 项 |
| [R650-4.9.8 迁移](docs/rounds/R650-migrate-4x.md) | CommitLog 导入工具，243 项 |
| [R651-315 统计](docs/rounds/R651-admin-315.md) | Broker 统计码 + 38 回归，244 项 |
| [R652-延时存储](docs/rounds/R652-schedule-topic.md) | SCHEDULE_TOPIC 镜像，245 项 |
| [R653-延时恢复](docs/rounds/R653-delay-recovery.md) | 重启恢复延时队列，246 项 |
| [R654-取消墓碑](docs/rounds/R654-delay-tombstone.md) | 取消不复活，247 项 |
| [R655-plain_acl](docs/rounds/R655-plain-acl.md) | 4.9.8 ACL YAML 兼容，249 项 |
| [R656-管理 ACL](docs/rounds/R656-admin-acl.md) | admin 命令授权，250 项 |
| [R657-328 生产者表](docs/rounds/R657-admin-328.md) | 生产者管理码，251 项 |
| [R658-就绪探针](docs/rounds/R658-readiness-raft.md) | /ready 接 Raft 领导权，252 项 |
| [R659-Raft 截断](docs/rounds/R659-raft-fork-truncation.md) | 分叉尾部截断验证，253 项 |
| [R660-迁移导出](docs/rounds/R660-migrate-export.md) | 目录扫描 + 反向导出，255 项 |
| [R661-329 清理](docs/rounds/R661-admin-329.md) | 过期 CommitLog 清理码，256 项 |
| [R662-317 统计](docs/rounds/R662-admin-317.md) | Broker 消费统计码，257 项 |
| [R663-307 降级](docs/rounds/R663-admin-307.md) | 运行信息降级，258 项 |
| [R664-abort/checkpoint](docs/rounds/R664-abort-checkpoint.md) | fail-stop + 元数据，260 项 |
| [R665-管理面 abort](docs/rounds/R665-admin-abort.md) | /abort、/checkpoint 接口，261 项 |
| [R666-真实 4.9.8](docs/rounds/R666-real-4x-store.md) | 真 broker 数据解析 + magic 修正，261 项 |
| [R667-迁移闭环](docs/rounds/R667-import-closed-loop.md) | 导入→mq-rust→4.9.8 消费，262 项 |
| [R668-快速启动](docs/rounds/R668-fast-start-snapshot.md) | checkpoint 快照跳过回放，264 项 |
| [R669-Trace 模型](docs/rounds/R669-trace-4x-model.md) | TraceBean/TraceContext + /traces/4x，265 项 |
| [R670-Raft 集群](docs/rounds/R670-raft-cluster.md) | 3 节点选主 + 复制验证，265 项 |
| [R671-故障切换](docs/rounds/R671-raft-failover.md) | kill leader → 重选/追平，265 项 |
| [R672-失联节点](docs/rounds/R672-raft-freeze.md) | SIGSTOP 冻结 → 重选/追平，265 项 |
| [R673-分区脚本](docs/rounds/R673-partition-script.md) | 双向分区演练脚本（多主机适用），265 项 |
| [R674-阶段复核](docs/35-阶段复核-G清单与1.0路线.md) | G 清单归档 + 1.0 路线，265 项 |
| [R675-百万基准](docs/rounds/R675-bench-million.md) | 1M 写入/启动实测（快照无收益），265 项 |
| [R676-trace 接收](docs/rounds/R676-trace-topic-ingest.md) | RMQ_SYS_TRACE_TOPIC 解析入库，266 项 |
| [R677-回放优化](docs/rounds/R677-restore-fastpath.md) | 恢复跳过逐条 CQ 写入，回放 -29%，266 项 |
| [R678-lazy 启动](docs/rounds/R678-lazy-startup.md) | CQ 索引启动原型，1M 启动 -42%，267 项 |
| [R679-lazy profile](docs/rounds/R679-lazy-profile.md) | 定位热点，lazy 1M 冷启动 3.5s（-90%），267 项 |
| [R680-lazy 达标](docs/rounds/R680-lazy-target.md) | index log 不再扫描，1M 启动 22ms |
| [R681-lazy 开关](docs/rounds/R681-lazy-flag.md) | `--lazy-startup` + 时间戳搜索保护，268 项 |
| [R682-lazy 管理面](docs/rounds/R682-lazy-admin.md) | 统计/retention/id 查询语义，270 项 |
| [R683-lazy retention](docs/rounds/R683-lazy-retention.md) | CQ 头裁剪 + base 持久化，271 项 |
| [R684-lazy 裁剪](docs/rounds/R684-lazy-trim.md) | CQ 头驱动的 commitlog 段裁剪，272 项 |
| [R685-lazy id 索引](docs/rounds/R685-lazy-id-index.md) | 按需构建 id→位点映射，273 项 |
| [R686-lazy VIEW_BY_ID](docs/rounds/R686-lazy-view-by-id.md) | CQ 反查 physical，VIEW_MESSAGE_BY_ID 可用 |
| [R687-lazy 时间索引](docs/rounds/R687-lazy-time-index.md) | 时间戳偏移搜索可用 |
| [R688-lazy bytes/age](docs/rounds/R688-lazy-bytes-age.md) | bytes/age retention + 时间索引二分，275 项 |
| [R689-lazy 统计](docs/rounds/R689-lazy-stats-bytes.md) | 索引汇总字节数，276 项 |
| [R690-netns 分区](docs/rounds/R690-netns-partition.md) | 双向网络分区演练通过 |
| [R691-admin 覆盖](docs/rounds/R691-admin-coverage.md) | 管理命令 admin 门禁扩到 10 个 |
| [R692-307 代理](docs/rounds/R692-307-proxy.md) | 请求关联 + 5s 超时，277 项 |
| [R693-307 路由](docs/rounds/R693-307-clientid.md) | clientId 精确投递 + 回退，278 项 |
| [R694-阶段复核](docs/35-阶段复核-G清单与1.0路线.md) | G 清单归档 + 1.0 门槛（R571–R693） |
| [R695-真实 tps](docs/rounds/R695-stats-tps.md) | 315/317 真实速率，279 项 |
| [R696-avgpt](docs/rounds/R696-avgpt.md) | 发送/消费延迟采样，279 项 |
| [R697-迁移基准](docs/rounds/R697-migrate-bench.md) | 1M 迁移 19.3k/s，lazy 启动 19ms |
| [R698-Docker 三节点](docs/rounds/R698-docker-raft.md) | 容器化 3 节点 Raft 集群通过 |
| [R699-容器故障切换](docs/rounds/R699-docker-failover.md) | 删除 leader 容器 → 重选/写入，K8s 多节点结论 |
| [R700-最终审计](docs/36-最终验收审计.md) | 130 轮收官审计与门槛对照 |
| [R701-分钟窗口](docs/rounds/R701-minute-window-stats.md) | 315/317 改 60s 滑动窗口 |
| [R702-TraceView](docs/rounds/R702-trace-view.md) | `/traces/view` 读取接口，280 项 |
| [R703-周期 checkpoint](docs/rounds/R703-checkpoint-interval.md) | `--checkpoint-interval-secs`，281 项 |
| [R704-审计更新](docs/36-最终验收审计.md) | 审计覆盖 R571–R703 |
| [R705-admin 修正](docs/rounds/R705-admin-heartbeat-fix.md) | 心跳不再被 admin 门禁误拦 |
| [R706-管理码](docs/rounds/R706-mgmt-codes.md) | 25/43/306/308 补全，282 项 |
| [R707-TopicStats](docs/rounds/R707-topic-stats-202.md) | 202 返回 TopicStatsTable，283 项 |
| [R708-get 统计](docs/rounds/R708-topic-get-stats.md) | get 计数/字节真实，284 项 |
| [R709-管理码](docs/rounds/R709-mgmt-200-300.md) | 205/209/210/214/219/311–313，285 项 |
| [R710-克隆位点](docs/rounds/R710-clone-offsets.md) | 302/314，286 项 |
| [R711-审计更新](docs/36-最终验收审计.md) | 审计覆盖 R571–R710 |
| [R712-消费组查询](docs/rounds/R712-query-topic-consume.md) | 300 QUERY_TOPIC_CONSUME_BY_WHO，287 项 |
| [R713-统计 sum](docs/rounds/R713-stats-sum-window.md) | 315 sum 改窗口计数，288 项 |
| [R714-直接消费](docs/rounds/R714-consume-directly.md) | 309 真代理，289 项 |
| [R715-222/223](docs/rounds/R715-invoke-broker.md) | 位点重置 + 状态代理，291 项 |
| [R716-发行说明](docs/37-1.0预览发行说明.md) | 1.0 预览发行说明 |
| [R717-lazy SDK](docs/rounds/R717-lazy-sdk-smoke.md) | lazy 启动 + 官方 4.9.8 SDK 端到端 |
| [R718-审计续](docs/36-最终验收审计.md) | 审计并入 R717 lazy SDK |
| [R719-一键验收](docs/rounds/R719-acceptance-script.md) | acceptance.sh quick 全绿 |
| [R720-验收 full](docs/rounds/R720-acceptance-full.md) | full 全绿（含 100k 迁移） |
| [R721-lazy offset](docs/rounds/R721-lazy-offset-stability.md) | 独立消费组 + offset 持久化，292 项 |
| [R722-验收二次](docs/rounds/R722-acceptance-full-2.md) | full 二次全绿（无重试） |
| [R723-验收 docker](docs/rounds/R723-acceptance-docker.md) | docker 模式全绿（3 节点 + 故障） |
| [R724-Broker KV](docs/rounds/R724-broker-kv.md) | 100/101/102/219 真实 KV，293 项 |
| [R725-终审刷新](docs/36-最终验收审计.md) | 293 项 + KV 纳入审计 |
| [R726-MQAdmin](docs/rounds/R726-admin-smoke.md) | 官方 4.9.8 管理命令实机通过 |
| [R727-验收含 admin](docs/rounds/R727-acceptance-admin.md) | quick 增加 admin_smoke 后全绿 |
| [R728-ACL 管理码](docs/rounds/R728-acl-codes.md) | 50/51/52/53，294 项 |
| [R729-重置位点](docs/rounds/R729-reset-220.md) | 220 真实重置，295 项 |
| [R730-回归确认](docs/rounds/R730-acceptance-regression.md) | acceptance quick 全绿 |
| [R731-重置边界](docs/rounds/R731-reset-bounds.md) | 220/222 参数校验，296 项 |
| [R732-ACL 热加载](docs/rounds/R732-acl-hot-reload.md) | 运行中重载 acl 文件，297 项 |
| [R733-终审刷新](docs/36-最终验收审计.md) | 297 项 + ACL/热加载纳入审计 |
| [R734-46/321 边界](docs/rounds/R734-check46-bounds.md) | 46 返回 true、321 越界拒绝，298 项 |
| [R735-回归确认](docs/rounds/R735-acceptance-regression.md) | acceptance quick 全绿 |
| [R736-无 ACL 的 52](docs/rounds/R736-acl-empty.md) | 未配置 ACL 时返回空账号，299 项 |
| [R737-差距复评](docs/rounds/R737-gap-recheck.md) | G1–G23 复核与剩余差距 |
| [R738-lazy 索引扫描](docs/rounds/R738-lazy-index-scan.md) | lazy 下按需查询，300 项 |
| [R739-lazy 索引端到端](docs/rounds/R739-lazy-index-e2e.md) | lazy 脚本断言索引非空 |
| [R740-迁移队列保留](docs/rounds/R740-migrate-queue-ids.md) | migrate-4x 保留原始 queueId，301 项 |
| [R741-迁移位点](docs/rounds/R741-migrate-offsets.md) | 导入 consumerOffset.json，302 项 |
| [R742-验收 full](docs/rounds/R742-acceptance-full-3.md) | full 模式含迁移基准全绿 |
| [R743-迁移闭环位点](docs/rounds/R743-validate-offsets.md) | 真实 store 闭环含位点断言 |
| [R744-迁移说明](docs/37-1.0预览发行说明.md) | 迁移用法与位点参数入发行说明 |
| [R745-运行时统计](docs/rounds/R745-runtime-counters.md) | 28 返回真实计数，303 项 |
| [R746-消费侧计数](docs/rounds/R746-runtime-get.md) | 28 消费计数/TPS |
| [R747-CQ 迁移结论](docs/rounds/R747-cq-migration-conclusion.md) | 二进制拷贝不可行，以重建代替 |
| [R748-阶段收口](docs/rounds/R748-stage-closure.md) | 303 项证据汇总与剩余项 |
| [R749-配置联动](docs/rounds/R749-config-overrides.md) | 25 更新可被 26 读到，304 项 |
| [R750-回归确认](docs/rounds/R750-acceptance-regression.md) | acceptance quick 全绿 |
| [R751-磁盘占比](docs/rounds/R751-disk-ratio.md) | 28 commitLogDiskRatio 真实值 |
| [R752-KV 持久化](docs/rounds/R752-kv-persistence.md) | KV 重启保留，305 项 |
| [R753-终审刷新](docs/36-最终验收审计.md) | 305 项与文档一致性 |
| [R754-/config 端点](docs/rounds/R754-admin-config.md) | 运行时覆盖可查，306 项 |
| [R755-ACL 运行时](docs/rounds/R755-acl-runtime.md) | 50/51 增删账号即时生效，307 项 |
| [R756-验收 full](docs/rounds/R756-acceptance-full-4.md) | full 全绿（307 项 + 迁移基准） |
| [R757-验收 docker](docs/rounds/R757-acceptance-docker-2.md) | docker 全绿（3 节点 + 故障） |
| [R758-ACL 持久化](docs/rounds/R758-acl-persist.md) | 运行时账号重启保留 |
| [R759-热加载合并](docs/rounds/R759-acl-reload-merge.md) | 重载后保留运行时账号，308 项 |
| [R760-回归确认](docs/rounds/R760-acceptance-regression.md) | quick 全绿（308 项） |
| [R761-拉取提交位点](docs/rounds/R761-pull-commit-offset.md) | PULL commitOffset 生效，309 项 |
| [R762-磁盘容量](docs/rounds/R762-disk-capacity.md) | 28 commitLogDirCapacity |
| [R763-303 覆盖](docs/rounds/R763-query-timespan-test.md) | QUERY_CONSUME_TIME_SPAN 测试，310 项 |
| [R764-延迟位点](docs/rounds/R764-delay-offset.md) | 45 延迟级别位点表，311 项 |
| [R765-回归确认](docs/rounds/R765-acceptance-regression.md) | quick 全绿（311 项） |
| [R766-验收 docker](docs/rounds/R766-acceptance-docker-3.md) | docker 全绿（311 项 + 故障） |
| [R767-namesrv 管理码](docs/rounds/R767-namesrv-codes.md) | 224/322，313 项 |
| [R768-阶段归档](docs/rounds/R768-stage-archive.md) | 313 项覆盖与剩余项归档 |
| [R769-第 200 轮](docs/rounds/R769-acceptance-full-5.md) | full 全绿（313 项 + 迁移基准） |
| [R770-触发清理](docs/rounds/R770-trigger-delete.md) | 27 触发保留清理，314 项 |
| [R771-52 响应头](docs/rounds/R771-acl52-headers.md) | ACL 版本字段 + 测试加固 |
| [R772-323 半消息](docs/rounds/R772-resume-half.md) | 半消息重查，315 项 |
| [R773-acl 偶发](docs/rounds/R773-acl-flake.md) | 端口竞态定位与存活窗口 |
| [R774-启动探测](docs/rounds/R774-startup-probe.md) | broker 应答后才交给测试 |
| [R775-稳定性确认](docs/rounds/R775-acceptance-no-retry.md) | quick 一次通过（无重试） |
| [R776-full 回归](docs/rounds/R776-acceptance-full-6.md) | full 一次通过（315 项 + 迁移） |
| [R777-docker 回归](docs/rounds/R777-acceptance-docker-4.md) | docker 全绿（315 项 + 故障） |
| [R778-gRPC 矩阵复核](docs/34-5x-RPC覆盖矩阵.md) | 17+16 RPC 函数复核 |
| [R779-回复消息结论](docs/rounds/R779-reply-message-conclusion.md) | 324/325/326 不实现及理由 |
| [R780-阶段收口](docs/rounds/R780-stage-closeout.md) | 315 项与已知缺口汇总 |
| [R781-KV/ACL 指标](docs/rounds/R781-metrics-gauges.md) | /metrics 新增两个 gauge，316 项 |
| [R782-ACL 拒绝计数](docs/rounds/R782-acl-denied-metric.md) | acl_denied_total，317 项 |
| [R783-Grafana 面板](docs/rounds/R783-grafana-panels.md) | KV/ACL 三个面板 |
| [R784-回归确认](docs/rounds/R784-acceptance-regression.md) | quick 一次通过（317 项） |
| [R785-220 时间戳+竞态根因](docs/rounds/R785-reset-ts-and-flake-root.md) | 按时间重置；Drop 不再删目录，318 项 |
| [R786-稳定性](docs/rounds/R786-stability.md) | 5 轮 broker 套件 + quick 全绿 |
| [R787-full 回归](docs/rounds/R787-acceptance-full-7.md) | full 一次通过（318 项 + 迁移） |
| [R788-docker 回归](docs/rounds/R788-acceptance-docker-5.md) | docker 全绿（318 项 + 故障） |
| [R789-阶段归档](docs/rounds/R789-stage-archive.md) | 318 项与 R781–R788 增量 |
| [R790-文档一致性](docs/36-最终验收审计.md) | 审计头与轮次数字对齐 |
| [R791-管理码 13](docs/rounds/R791-query-broker-offset.md) | QUERY_BROKER_OFFSET，319 项 |
| [R792-订阅组 201](docs/rounds/R792-groups-201.md) | 201 覆盖测试，320 项 |
| [R793-212 重置](docs/rounds/R793-reset-212.md) | broker 按时间重置，321 项 |
| [R794-清理空主题](docs/rounds/R794-clean-unused-topic.md) | 316 清理，322 项 |
| [R795-回归确认](docs/rounds/R795-acceptance-322.md) | quick 一次通过（322 项） |
| [R796-213 调整线程池](docs/rounds/R796-adjust-213.md) | 代理到消费端，323 项 |
| [R797-full 回归](docs/rounds/R797-acceptance-full-8.md) | full 一次通过（323 项 + 迁移） |
| [R798-docker 回归](docs/rounds/R798-acceptance-docker-6.md) | docker 全绿（323 项 + 故障） |
| [R799-主题权限](docs/rounds/R799-topic-perm.md) | 只读主题与 327，324 项 |
| [R800-权限持久化](docs/rounds/R800-perm-persist.md) | perm 落盘 + suggest 去抖，325 项 |
| [R801-回归确认](docs/rounds/R801-acceptance-325.md) | quick 一次通过（325 项） |
| [R802-full 回归](docs/rounds/R802-acceptance-full-9.md) | full 一次通过（325 项 + 迁移） |
| [R803-docker 回归](docs/rounds/R803-acceptance-docker-7.md) | docker 全绿（325 项 + 故障） |
| [R804-阶段归档](docs/rounds/R804-stage-archive-2.md) | 325 项与 R791–R803 增量 |
| [R805-211 重置代理](docs/rounds/R805-reset-211.md) | 消费端重置，326 项 |
| [R806-稳定性](docs/rounds/R806-workspace-loop.md) | 全工作区 3 轮全绿（326） |
| [R807-namesrv 配置](docs/rounds/R807-namesrv-config.md) | 318/319，327 项 |
| [R808-回归确认](docs/rounds/R808-acceptance-327.md) | quick 一次通过（327 项） |
| [R809-阶段归档](docs/rounds/R809-stage-archive-3.md) | 327 项与 R805–R808 增量 |
| [R810-namesrv 覆盖持久化](docs/rounds/R810-namesrv-persist.md) | 318/319 落盘，328 项 |
| [R811-full 回归](docs/rounds/R811-acceptance-full-10.md) | full 一次通过（328 项 + 迁移） |
| [R812-docker 回归](docs/rounds/R812-acceptance-docker-8.md) | docker 全绿（328 项 + 故障） |
| [R813-阶段归档](docs/rounds/R813-stage-archive-4.md) | 328 项与 R809–R812 增量 |
| [R814-回顾回归](docs/rounds/R814-acceptance-328.md) | quick 一次通过（328 项） |
| [R815-最终核验](docs/rounds/R815-final-verification.md) | 三模式 + 远程一致性 |
| [R816-最终门禁](docs/rounds/R816-final-gate.md) | 328 项复跑 + 陈旧数字扫描 |
| [R817-目标收束](docs/rounds/R817-goal-close.md) | 对标→计划→实现→测试→文档→提交闭环 |
| [R818-性能基线](docs/rounds/R818-perf-baseline.md) | 压测器 + mq-rust 首次基线 |
| [R819-性能对比初版](docs/rounds/R819-perf-compare.md) | 同客户端 vs RocketMQ 4.9.8 |
| [R820-重复与方差](docs/rounds/R820-perf-repeats.md) | 3 次重复 + 预热修正 |
| [R821-S1 稳定结果](docs/rounds/R821-perf-s1.md) | 预热后 5 次中位数 |
| [R822-S2/S3](docs/rounds/R822-perf-s2-s3.md) | 4 KiB 与异步发送 |
| [R823-异步扩展性](docs/rounds/R823-perf-async-scale.md) | 8 线程扩展与失败语义 |
| [R824-p999 排查](docs/rounds/R824-perf-p999.md) | 尾延迟与并发无关 |
| [R825-服务端时延直方图](docs/rounds/R825-perf-send-hist.md) | 长尾来自 broker（329 项） |
| [R826-长尾对照](docs/rounds/R826-perf-tail.md) | 禁索引/checkpoint/trace 均不消除 |
| [R827-消费对照](docs/rounds/R827-perf-consume.md) | 同组多消费者，983 vs 975 |
| [R828-性能汇总](docs/rounds/R828-perf-summary.md) | 结论摘要与优化建议 |
| [R829-功能规划](docs/rounds/R829-functional-plan.md) | 功能现状与 F1–F5 步骤 |
| [R830-回归确认](docs/rounds/R830-acceptance-329.md) | quick 一次通过（329 项） |
| [R831-审计开销](docs/rounds/R831-perf-audit.md) | 负结果：F4 暂不实施 |
| [R832-回复消息](docs/rounds/R832-reply-message.md) | 324/325→326 定向推送（331 项） |
| [R833-回复等价化](docs/rounds/R833-reply-equivalent.md) | 同步等待 + 可选落盘 |
| [R834-回复开关](docs/rounds/R834-reply-flag.md) | `--store-reply-message` 配置化 |
| [R835-回归确认](docs/rounds/R835-acceptance-331.md) | quick 一次通过（331 项） |
| [R836-full 回归](docs/rounds/R836-acceptance-full-11.md) | full 一次通过（331 + 迁移） |
| [R837-docker 回归](docs/rounds/R837-acceptance-docker-9.md) | docker 全绿（331 + 故障切换） |
| [R838-同批次复测](docs/rounds/R838-perf-same-batch.md) | 6,845 vs 7,117 TPS（结论修正） |
| [R839-性能口径统一](docs/rounds/R839-perf-consistency.md) | 各文档统一为同批次数据 |
| [R840-消费同批次](docs/rounds/R840-perf-consume-batch.md) | 974 vs 977 TPS（一致） |
| [R841-性能收尾](docs/rounds/R841-perf-closeout.md) | 同批次结论与口径标注 |
| [R842-S2/S3 同批次](docs/rounds/R842-perf-s2s3-batch.md) | 4KiB 持平；异步差 29% |
| [R843-异步排查](docs/rounds/R843-async-diag.md) | worker 无效、索引约 6% |
| [R844-SEND 阶段计时](docs/rounds/R844-send-phases.md) | append 占 85% |
| [R845-写线程对比](docs/rounds/R845-writer-vs-inline.md) | group-commit 更慢；瓶颈是锁竞争 |
| [R846-性能限制归档](docs/rounds/R846-perf-limitation.md) | 异步差 29% 列为已知限制 |
| [R847-数据补全+quick](docs/rounds/R847-groupcommit-quick.md) | group-commit 中位 9,255；quick 331 |
| [R848-K8s 可行性](docs/rounds/R848-k8s-feasibility.md) | 多节点仍受限；新增 emptyDir 覆盖 |
| [R849-F2 可行性](docs/rounds/R849-f2-cq-feasibility.md) | 真实 CQ 差异已定位（3 项） |
| [R850-F2 直读 CQ](docs/rounds/R850-f2-cq-read.md) | consumequeue 播种成功（332 项） |
| [R851-F2 完成](docs/rounds/R851-f2-direct-read.md) | 真实 4.9.8 存储直读消费 3/3（334 项） |
| [R852-full 回归](docs/rounds/R852-acceptance-334.md) | full 一次通过（334 + 迁移）+ clippy 修正 |
| [R853-docker 回归](docs/rounds/R853-acceptance-docker-10.md) | docker 全绿（334 + 故障切换） |
| [R854-index 评估](docs/rounds/R854-index-assessment.md) | 真实 index 可读但键查询不兼容，暂不复用 |
| [R855-限制汇总](docs/rounds/R855-limitations-quick.md) | 9 条已知限制；quick 通过（333） |
| [R856-文档巡检](docs/rounds/R856-doc-audit.md) | 824 份文档、0 断链、计数说明 |
| [R857-性能复测](docs/rounds/R857-perf-recheck.md) | 6,369 vs 7,040 TPS（含 F2 无回归） |
| [R858-docker 回归](docs/rounds/R858-acceptance-docker-11.md) | docker 全绿（333 + 故障切换） |
| [R859-full 回归](docs/rounds/R859-acceptance-full-12.md) | full 一次通过（333 + 迁移） |
| [R860-p999 重复](docs/rounds/R860-p999-repeat.md) | 22–44ms；服务端 >10ms 仅 20–26/25k |
| [R861-慢请求归因](docs/rounds/R861-slow-send.md) | 17/25k 全部 append 主导（≥99.7%） |
| [R862-慢请求复现](docs/rounds/R862-slow-repro.md) | 3/3 复现；突发成簇 |
| [R863-flush 对照](docs/rounds/R863-flush-tradeoff.md) | flush 间隔是 p999 主因（5–49ms） |
| [R864-调优指引+docker](docs/rounds/R864-tuning-guide-docker.md) | docs/38 §8；docker 全绿 |
| [R865-发行说明+去抖](docs/rounds/R865-release-notes-flake.md) | 发行说明到 R864；slave_role 去抖；full 333 |
| [R866-docker 回归](docs/rounds/R866-acceptance-docker-12.md) | docker 全绿（333 + 故障切换） |
| [R867-巡检+quick](docs/rounds/R867-audit-quick.md) | 835 份文档、0 断链；quick 无重试 |
| [R868-SEND 流水线（负）](docs/rounds/R868-send-pipeline-negative.md) | 略慢 5%；瓶颈仍是锁竞争 |
| [R869-full 回归](docs/rounds/R869-acceptance-full-13.md) | full 一次通过（333，无重试） |
| [R870-docker 回归](docs/rounds/R870-acceptance-docker-13.md) | docker 全绿（333 + 故障切换） |
| [R871-同步刷盘代价](docs/rounds/R871-sync-flush-cost.md) | 116 TPS、p50 33ms；约慢 55× |
| [R872-同步+批处理](docs/rounds/R872-sync-group.md) | 170–235 TPS；约 2×，仍非实用 |
| [R873-full 回归](docs/rounds/R873-acceptance-full-14.md) | full 一次通过（333，无重试） |
| [R874-docker 回归](docs/rounds/R874-acceptance-docker-14.md) | docker 全绿（第 15 次，new_leader=2） |
| [R875-巡检+quick](docs/rounds/R875-audit-quick.md) | 843 份文档、0 断链；quick 无重试 |
| [R876-热路径清理](docs/rounds/R876-env-cache.md) | 慢请求阈值 OnceLock 缓存（无语义变化） |
| [R877-quick 回归](docs/rounds/R877-quick-333.md) | quick 一次通过（333，无重试） |
| [R878-docker 回归](docs/rounds/R878-acceptance-docker-15.md) | docker 全绿（第 16 次） |
| [R879-异步 flush2000](docs/rounds/R879-async-flush2000.md) | 7,584 vs 9,242（弱信号，不改默认） |
| [R880-异步三向 5 次](docs/rounds/R880-async-3way.md) | flush 2000 约 +6%，不改默认 |
| [R881-功能对标总表](docs/rounds/R881-functional-matrix.md) | docs/36 §10 汇总；quick 333 |
| [R882-full 回归](docs/rounds/R882-acceptance-full-15.md) | full 一次通过（333，无重试） |
| [R883-docker 回归](docs/rounds/R883-acceptance-docker-16.md) | docker 全绿（第 17 次，new_leader=3） |
| [R884-分片对照](docs/rounds/R884-shards.md) | shards 2/4 约 +6%（可选调优） |
| [R885-探索记录](docs/rounds/R885-async-exploration-log.md) | 异步优化负结果合集；quick 333 |
| [R886-docker 回归](docs/rounds/R886-acceptance-docker-17.md) | docker 全绿（第 18 次） |
| [R887-收尾验证](docs/rounds/R887-final-verification.md) | 目标逐项证据 + full 333 |
| [R888-append 剖析+CQ 优化](docs/rounds/R888-append-profile-cq.md) | 分项 51.2µs/条；A/B 中位 +11.7% |
| [R889-索引单锁重构](docs/rounds/R889-index-single-lock.md) | 双锁合并；中位 +3.5%（噪声内） |
| [R890-持久化剖析](docs/rounds/R890-persist-profile.md) | encode 5.7µs + 写 6.6µs；余量在 store 外 |
| [R891-索引分片（负）](docs/rounds/R891-index-shards-negative.md) | 分片无收益，已回退 |
| [R892-单线程分解+encode 复用](docs/rounds/R892-single-thread-split-encode.md) | 服务端 78.5µs / 客户端 83.2µs；A/B +2.1% |
| [R893-线程扩展曲线](docs/rounds/R893-scaling-curve.md) | 4 线程 = 平台 12.4k；8/16 下降 |
| [R894-CQ 移出队列锁](docs/rounds/R894-cq-outside-queue-lock.md) | 缩短临界区；A/B 中位 +4.5% |
| [R895-CQ 读锁（负）](docs/rounds/R895-cq-readlock-negative.md) | 精确分项；读锁快路径更慢，已回退 |
| [R896-index 键零分配](docs/rounds/R896-index-keys-alloc.md) | 去掉 3–4 次分配；A/B +4.6% |
| [R897-index log（负）](docs/rounds/R897-index-log-negative.md) | 借用+缓冲更慢 5.2%，已回退 |
| [R898-CQ 表分片（负）](docs/rounds/R898-cq-shard-negative.md) | 分片 -5.0%，已回退 |
| [R899-启动 scan_each](docs/rounds/R899-startup-scan-each.md) | 50k 启动 -8.8%（1,314 vs 1,440ms） |
| [R900-lazy scan_each](docs/rounds/R900-lazy-scan-each.md) | 200k 首次查 ID -3.2%；新增 bench --lookup-id |
| [R901-优化阶段总结](docs/rounds/R901-optimization-summary.md) | R888–R900：7 项保留、4 项负结果、7 组剖析 |
| [R902-二次对标 RocketMQ](docs/rounds/R902-rebench-4x.md) | 异步 -15.2%；同步 +6.9%（p99 更好、p999 更差） |
| [R903-store 模块拆分](docs/rounds/R903-store-module-split.md) | 5,701 行拆为 mod/tests/index_keys；当时 333 项不变 |
| [R904-整体性能指标](docs/rounds/R904-overall-metrics.md) | 见 [docs/42](docs/42-整体性能指标.md)：异步 12,384 / 同步 6,981 / 消费 975 TPS |
| [R905-read 模块拆分+集成测试](docs/rounds/R905-read-module-and-it.md) | read 方法外移；新增 334 项（含集成测试） |
| [R906-append 模块+lazy 测试](docs/rounds/R906-append-module-and-lazy-it.md) | append/CQ 写入外移；测试 335 项 |
| [R907-release 指标与对标](docs/rounds/R907-release-metrics.md) | release：异步 15,408 vs 10,823（+42.4%）、同步 8,065 vs 5,056（+59.5%） |
| [R908-release 复核](docs/rounds/R908-release-rechecks.md) | release 口径固化；R894 +3.6% 仍成立、R899 无差异 |
| [R909-release 微优化复核](docs/rounds/R909-release-micro-opts.md) | R892/R896 在 release 下无收益，性能声明仅保留 R894 |
| [R910-优化结论表+文档巡检](docs/rounds/R910-conclusions-and-docs.md) | 新增 [docs/43](docs/43-优化结论表.md)；修正过时口径 |
| [R911-full 验收](docs/rounds/R911-full-acceptance.md) | gate+sdk4+sdk5+sdk_lazy+admin_smoke+migrate_100k 全 PASS |
| [R912-release 重复测量](docs/rounds/R912-release-repeats-and-batching-feasibility.md) | 消费 984 vs 975（持平）；启动 263ms/lazy<1ms；批量可行性 [docs/44](docs/44-连接级批量可行性.md) |
| [R913-half/延时模块+测试](docs/rounds/R913-half-module-and-delay-test.md) | 事务/延时外移；测试 336 项 |
| [R914-replica/订阅模块+测试](docs/rounds/R914-replica-subscriptions.md) | 复制/订阅外移；测试 337 项 |
| [R915-读取/偏移模块+延时恢复测试](docs/rounds/R915-read-offsets-and-delay-recovery.md) | 读取/偏移外移；测试 338 项 |
| [R916-管理模块+半消息恢复测试](docs/rounds/R916-admin-module-and-half-recovery.md) | 管理/元数据外移；测试 339 项 |
| [R917-p999 刷盘归因](docs/rounds/R917-p999-flush-attribution.md) | flush 200ms→p999 43ms；2000ms→3.5ms |
| [R918-同步刷盘成本+调优文档](docs/rounds/R918-sync-flush-and-tuning-docs.md) | sync flush ~113 TPS、group-commit ~215；docs/38、43 更新 |
| [R919-结构重组后 quick](docs/rounds/R919-quick-after-restructure.md) | 339 项 + sdk4/sdk5/lazy/admin 全 PASS |
| [R920-SEND 解析复用](docs/rounds/R920-send-parse-extraction.md) | 提取 `parse_send_message`；quick 全绿 |
| [R921-流水线度测量](docs/rounds/R921-pipeline-depth.md) | 异步 6.7 帧/读、同步 0.92；批量合并有空间 |
| [R922-finish_send 提取](docs/rounds/R922-finish-send-extraction.md) | SEND 后处理复用；quick 全绿 |
| [R923-连接级合并（负）](docs/rounds/R923-coalesce-negative.md) | -7.4%（0/3 对占优），已回退 |
| [R924-持久化集成测试](docs/rounds/R924-persistence-tests.md) | 位点/主题权限重开保持；测试 341 项 |
| [R925-quick 回归+收尾](docs/rounds/R925-quick-and-goal-closeout.md) | 341 项全 PASS；六项子目标证据汇总 |
| [R926-网络层调优](docs/rounds/R926-network-tuning.md) | TCP_NODELAY +1.0% 保留；响应批量写持平回退 |
| [R927-客户端并发](docs/rounds/R927-client-concurrency.md) | broker 仅 0.14 核；retry0 +11.4%、callback16 +6.9% |
| [R928-客户端实例/消费侧](docs/rounds/R928-client-instances-and-consume.md) | 独立实例负收益；消费 1,463 TPS 时 broker 0.01 核 |
| [R929-统一默认+重做对照](docs/rounds/R929-bench-defaults-rebench.md) | 默认 retry0；异步 17,123 vs 15,049（+13.8%） |
| [R930-异步吞吐收尾](docs/rounds/R930-async-throughput-closeout.md) | 结论/负结果/瓶颈归因汇总 |
| [R931-系统调优基线](docs/rounds/R931-system-baseline-listener.md) | WSL/OS 现状；listener backlog 4096（持平保留） |
| [R932-tokio worker/OS sysctl](docs/rounds/R932-tokio-workers-os-sysctl.md) | worker 默认 4（+8.5%）；sysctl 无效果；清单见 [docs/46](docs/46-系统调优清单.md) |
| [R933-socket 缓冲（负）](docs/rounds/R933-socket-buffers-negative.md) | 256KB 缓冲 -11.9%，默认内核更优 |
| [R934-SO_REUSEPORT（负）](docs/rounds/R934-reuseport-negative.md) | accept 分片 -1.5%，已回退 |
| [R935-整体效果复核+端口守卫](docs/rounds/R935-tuning-effect-and-port-guard.md) | 前后对比 -2.9%（噪声内）；新增端口范围校验 |
| [R936-可行性探测+调优收尾](docs/rounds/R936-feasibility-and-closeout.md) | TFO/BBR/busy-poll 不可用；清单见 [docs/46](docs/46-系统调优清单.md) |
| [R937-绑核/io_uring/DPDK/TFO 抓包](docs/rounds/R937-pinning-uring-dpdk-tfo.md) | 绑核 -5.9%；TFO 抓包证实客户端不发；io_uring/DPDK 不可用 |
| [R938-tokio→monoio 评估](docs/47-monoio评估.md) | 吞吐收益≈0、CPU 节省上限 0.02–0.05 核；不建议替换 |
| [R939-文档一致性核对](docs/rounds/R939-docs-consistency.md) | 测试数/版本/坏转义修正；1,303 链接有效 |
| [R940-表格与基线复核](docs/rounds/R940-table-and-baseline-fixes.md) | 修复压平表格；docs/43 补 R926–R939；docs/35 加时点标注 |
| [R941-文档地图补全](docs/rounds/R941-doc-map-and-status.md) | README §3 补 19 行；docs/44 状态改为已证否 |
| [R942-版本一致性](docs/rounds/R942-version-consistency.md) | mq-tc `--version`、/version、Dockerfile label 统一为 0.9.0-rc.1 |
| [R943-合并核查+full+docker+性能](docs/rounds/R943-merge-check-full-and-perf.md) | 仅 main 无分支可合；full/docker 全绿；异步对 RocketMQ +32.9% |
| [图表索引](docs/图表索引.md) | PNG/PlantUML |
| [33-对标复评与实施计划](docs/33-对标复评与实施计划.md) | 1:1 差距、里程碑、验收 |
| [34-5.x RPC 覆盖矩阵](docs/34-5x-RPC覆盖矩阵.md) | 17 Messaging + 16 Admin 的语义/测试/SDK 覆盖与 G1–G20 收官状态 |
| [35-阶段复核与 1.0 路线](docs/35-阶段复核-G清单与1.0路线.md) | R694：G1–G23 最终状态、证据入口、1.0 验收门槛 |
| [36-最终验收审计](docs/36-最终验收审计.md) | R940：341 项测试、SDK/容器/集群证据与 1.0 门槛对照 |
| [37-1.0 预览发行说明](docs/37-1.0预览发行说明.md) | 能力范围、快速开始、使用注意与已知缺口 |
| [38-性能对标规划](docs/38-性能对标规划.md) | release 延迟调优目标与方案 |
| [39-性能对标结果](docs/39-性能对标结果.md) | §44–§54 结果、负结果与结论 |
| [40-功能对标与实施规划](docs/40-功能对标与实施规划.md) | 功能/性能对照与实施状态 |
| [42-整体性能指标](docs/42-整体性能指标.md) | §8–§13 release 基线与瓶颈归因 |
| [43-优化结论表](docs/43-优化结论表.md) | 保留/回退优化与测试数一览 |
| [44-连接级批量可行性](docs/44-连接级批量可行性.md) | R923 已证否（-7.4%），已回退 |
| [45-客户端并发与吞吐](docs/45-客户端并发与吞吐.md) | retry0/callback16、实例与消费 CPU |
| [46-系统调优清单](docs/46-系统调优清单.md) | socket/tokio/TCP/OS 结论与可行性 |
| [47-monoio 评估](docs/47-monoio评估.md) | 替换 tokio 的预期收益分析 |
| [48-文档一致性核对](docs/48-文档一致性核对.md) | 本轮核对方法与修正清单 |
| [17-运维手册](docs/17-运维手册.md) | 启动、配置与排障 |
| [18-容器化差距](docs/18-容器化差距.md) | Docker/k8s 边界 |
| [19-1.0差距清单](docs/19-1.0差距清单.md) | 早期差距记录 |
| [25-Raft日志复制设计](docs/25-Raft日志复制设计.md) | Raft 日志复制设计 |
| [26-1.0-Raft与硬件阻塞](docs/26-1.0-Raft与硬件阻塞.md) | 硬件/环境边界 |
| [27-动态加节点设计](docs/27-动态加节点设计.md) | 动态扩容设计 |
| [30-收尾规划](docs/30-收尾规划.md) | 收尾事项清单 |
| [31-raft-state-fields](docs/31-raft-state-fields.md) | `/raft/state` 字段说明 |
| [32-1.0-checklist](docs/32-1.0-checklist.md) | 1.0 检查表 |
| [审计-存储](docs/research/audit-2026-12-store.md) | CommitLog/CQ/IndexFile/刷盘 |
| [审计-协议](docs/research/audit-2026-12-protocol.md) | RequestCode 37/95、gRPC、mq-client |
| [审计-语义](docs/research/audit-2026-12-features.md) | 事务/延时/消费/轨迹/ACL |
| [审计-HA](docs/research/audit-2026-12-ha.md) | Raft/TC/Controller/部署清单 |

分阶段报告：`docs/rounds/R01.md` … `R572`（R174/R185/R189/R200/R203/R206/R214/R215/R219/R221/R230/R231/R234/R248/R271/R288/R295/R316/R349/R361/R367/R375/R378/R396/R397/R402/R404/R408/R412/R418/R419/R431/R433/R442/R458/R478/R480/R498/R503/R504/R506/R512/R517/R527 为负结果）；剩余规划见 [28-剩余规划-排除5万](docs/28-剩余规划-排除5万.md)；1.0 剩余计划见 [22-1.0剩余工作计划](docs/22-1.0剩余工作计划.md)，接手见 [23-交付交接](docs/23-交付交接.md)；最终验收见 [16-最终验收报告](docs/16-最终验收报告.md)，交付说明见 [21-最终交付说明](docs/21-最终交付说明.md)，交付索引见 [20-交付索引](docs/20-交付索引.md)。

Windows 分发包：本地执行 `scripts/build-dist.ps1` 生成 `dist/mq-rust-0.9.0-rc.1-win64.zip`（`dist/` 不入库，源码仓库不提供二进制）。

---

## 4. 快速开始（无 Docker）

```powershell
cargo build --release -p mq-namesrv -p mq-broker -p mq-tc

# 单机栈
powershell -ExecutionPolicy Bypass -File deploy/native/start-mq-rust.ps1
# 19877 namesrv / 20921 broker / 19191 tc / 19090 metrics / 19091 admin

# 三节点 TC
powershell -ExecutionPolicy Bypass -File deploy/native/start-tc-cluster.ps1

powershell -ExecutionPolicy Bypass -File deploy/native/stop-mq-rust.ps1
powershell -ExecutionPolicy Bypass -File deploy/native/stop-tc-cluster.ps1
```

手工启动：

```powershell
target\release\mq-namesrv.exe --listen 127.0.0.1:9877 --broker-addr 127.0.0.1:10921
target\release\mq-broker.exe --listen 127.0.0.1:10921 --namesrv 127.0.0.1:9877 `
  --tc-url http://127.0.0.1:19401,http://127.0.0.1:19402,http://127.0.0.1:19403 `
  --tc-reconcile-ms 2000 --inbox-path G:/data/inbox.log
target\release\mq-tc.exe --id 1 --raft-listen 127.0.0.1:19301 --api-listen 127.0.0.1:19401 `
  --peers 1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303 --data-dir G:/data/tc-1
```

---

## 5. 测试

```powershell
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

# 官方 SDK 互通冒烟（WSL/Linux，一条命令）
scripts/sdk-smoke.sh 4x

# RocketMQ SDK
powershell -ExecutionPolicy Bypass -File tests/compat/run-smoke.ps1 -Push -Topic MQ_RUST_PUSH
powershell -ExecutionPolicy Bypass -File tests/compat/run-smoke.ps1 -Order -Topic MQ_RUST_ORDER
powershell -ExecutionPolicy Bypass -File tests/compat/run-smoke.ps1 -Inbox -Topic MQ_RUST_INBOX
powershell -ExecutionPolicy Bypass -File tests/compat/run-mqadmin.ps1 127.0.0.1:9877 clusterList
```

---

## 6. 目录

```text
crates/
  mq-common/      错误、配置、Message
  mq-protocol/    Remoting 帧、命令、消息编解码
  mq-store/       CommitLog / ConsumeQueue
  mq-broker/      Broker、事务、CQ、索引、Inbox
  mq-namesrv/     NameServer
  mq-tc/          TC Raft（TCP + WAL + snapshot）
  mq-txn/ mq-client/ mq-observability/
tests/compat/     Java SDK 兼容测试
deploy/           Dockerfile / compose / native / k8s
docs/             设计文档与分阶段报告
diagrams/         PlantUML
```

---

## 7. 已知缺口（2026-12 复评）

> 本节以代码审计为准；完整差距、证据与计划见 [33-对标复评与实施计划](docs/33-对标复评与实施计划.md) 与四份审计（[存储](docs/research/audit-2026-12-store.md)、[协议](docs/research/audit-2026-12-protocol.md)、[语义](docs/research/audit-2026-12-features.md)、[HA/部署](docs/research/audit-2026-12-ha.md)）。

| 维度 | 现状 |
|---|---|
| 协议 | 4.9.8 线格式逐字段一致；95 个 RequestCode 覆盖 37 个（38.9%）；5.x `apache.rocketmq.v2` 数据面 0/17 |
| 路由 | NameServer 仍是单 broker 静态路由，`REGISTER_BROKER/HEART_BEAT` 不更新路由表 |
| 存储 | CommitLog 有 12B `MQR1` 外层头、不预分配、无 `BLANK_MAGIC`；CQ 文件名用条目号而非字节偏移；IndexFile 尺寸 420,000,040B 正确但 header 语义不同 |
| 刷盘/恢复 | 无组提交、无 `FLUSH_DISK_TIMEOUT`、CQ/Index 不 fsync、无 checkpoint/abort；启动全量回放 |
| HA | openraft 自研，非 DLedger/Controller；Raft/TC 日志不 fsync；快照传输未实现；quorum 按 ack 帧计数 |
| 事务/延时 | Half/Op 落盘、回查参数近似 4.9.8；延时未使用 `SCHEDULE_TOPIC_XXXX` |
| 消费 | `LOCK_BATCH_MQ` 为假锁；重试无退避阶梯；本版已修位点 `QUERY_NOT_FOUND(22)` 语义 |
| 5.x | Proxy、POP、SimpleConsumer、LiteTopic、TimerWheel 均未实现 |
| 客户端 | `mq-client` 仍是空壳（`send()` 直接返回 `Ok(())`） |
| 容器 | 宿主 Docker/Kiri 不可用（`Kiri's setup isn't finished`），K8s 验收待环境恢复 |
| 性能 | 4C8T/HDD 下 600s 未达 failed ≤1%、p99 ≤10s；不宣称 5 万 TPS |

---

## 8. 后续优先级

见 [33-对标复评与实施计划](docs/33-对标复评与实施计划.md) §4–§5：P0 = NameServer 动态路由、CommitLog 文件格式、刷盘/恢复、Raft fsync 与快照追赶；P1 = 消费语义与 4.9.8 管理面；P2 = 5.x gRPC 数据面与容器化；P3 = 性能（受硬件限制）。

