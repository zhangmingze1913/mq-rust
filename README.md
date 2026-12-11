# MQ-rust

> Rust 实现的消息中间件：兼容 **Apache RocketMQ 4.9.8 Remoting 协议与 Java SDK**，同时提供 **5.x gRPC** 接口；
> 内置 CommitLog/ConsumeQueue 存储、事务/延时/死信/顺序消息、TC（事务协调）Raft 三副本、主从复制与可观测性。

- **版本**：`1.0.0`（发布判定与已知运维事项见 [docs/32](docs/32-1.0-checklist.md)）
- **测试**：`cargo test --workspace` → **361 passed / 0 failed**；fmt/clippy 干净
- **验收**：`scripts/acceptance.sh quick|full|docker` 均通过（R947 时复核 R943 结果；full 含 `migrate_100k`，docker 含三节点 Raft 故障切换）
- **协议**：4.9.8 Remoting（官方 Java SDK 互通）与 5.x gRPC（Simple/Push/PushRetry/PushDlq 冒烟）
- **性能（release，同批中位）**：异步 17,123 vs RocketMQ 15,049 TPS（R929）；同步 8,065 vs 5,056，p99 约 1/3（R907）；详见 [docs/42](docs/42-整体性能指标.md) §8–§9 与 [docs/39](docs/39-性能对标结果.md)
- **仓库**：`zhangmingze1913/mq-rust`（`main`），版本 `1.0.0`（tag 由发布流程创建）

---

## 1. 架构

```text
Producer / Consumer（RocketMQ Java SDK 4.9.8 / 5.x）
        │ Remoting（4.9.8）        │ gRPC（5.x）
        ▼                          ▼
   mq-namesrv（动态路由）      mq-broker（gRPC 服务）
        │ 路由注册/查询             │
        ▼                          ▼
                     mq-broker
   ├─ CommitLog（分片 / CRC / 恢复 / 4.9.8 格式直读）
   ├─ ConsumeQueue（持久化索引、冷读、分片）
   ├─ msgId / key 索引（index 日志）
   ├─ Half / 延时 / 重试 WAL 与 SCHEDULE_TOPIC 语义
   ├─ consumer offset 持久化（启动/周期压缩）
   ├─ 主从复制 / promote / 同步复制 ACK
   ├─ 定时 checkpoint / abort / purge
   └─ TC outbox / reconciliation
        │ HTTP
        ▼
   mq-tc ×3（openraft TCP + WAL + snapshot + 压缩）
```

设计细节：[00-项目总览](docs/00-项目总览.md)、[06-技术架构](docs/06-技术架构.md)、[25-Raft日志复制设计](docs/25-Raft日志复制设计.md)。

## 2. 核心能力

### 协议与客户端

| 能力 | 状态 |
|---|---|
| 4.9.8 Remoting（发送/拉取/心跳/位点/管理码） | ✅ 官方 Java SDK 互通，管理码随轮次补齐 |
| 5.x gRPC Messaging / Admin | ✅ 17 + 16 个方法（[覆盖矩阵](docs/34-5x-RPC覆盖矩阵.md)），官方 4 类客户端冒烟 |
| gRPC TLS / ACL / 长轮询 / FIFO 组 | ✅ |
| NameServer 动态路由（注册/心跳/路由查询） | ✅ R577–R579 |
| 307 请求代理（clientId 定向） | ✅ |
| Rust 客户端 `mq-client` | ✅ 内部客户端（发送/拉取/路由缓存） |

### 消息语义

| 能力 | 状态 |
|---|---|
| 普通 / 同步 / 异步 / oneway | ✅ |
| 批量、Tag、SQL92 过滤 | ✅ |
| 顺序消息（FIFO 组、队头串行） | ✅ |
| 延时消息（18 级 + `__STARTDELIVERTIME`）与取消 | ✅ |
| 事务消息（half / commit / rollback / check-back / 超时） | ✅ |
| 死信 DLQ、重试与退避、幂等生产 | ✅ |
| 回复消息 324/325/326（clientId 定向） | ✅ |
| consumer 位点持久化、Inbox 幂等消费 | ✅ |

### 存储

| 能力 | 状态 |
|---|---|
| CommitLog 分段、分片、CRC、恢复 | ✅ |
| ConsumeQueue 持久化 + 冷读 + 分段 | ✅ |
| 4.9.8 commitlog/consumequeue 直读（`--commitlog-format rocketmq`） | ✅ 真实样本 3/3 |
| `migrate-4x` 导入/导出、目录扫描 | ✅ |
| 保留策略（条数/字节/TTL）与段删除 | ✅ |
| 位点/元数据日志 + 周期压缩、checkpoint/abort | ✅ |
| lazy 启动（1M 消息 22ms，跳过回放） | ✅ |

### 高可用与复制

| 能力 | 状态 |
|---|---|
| TC 三节点 Raft（WAL/snapshot/压缩） | ✅ 多进程 + kill leader |
| Broker 主从复制、`--promote-to`、`--sync-replicate` ACK | ✅ |
| 路由 epoch / 事件栅栏 / fence token | ✅ |
| Raft 崩溃、失联、netns 双向分区演练 | ✅ |
| Docker 三节点 + leader 故障切换 | ✅（`acceptance.sh docker`） |
| Kubernetes 多节点矩阵 | ❌ 未验证（环境受限） |

### 运维、安全与观测

| 能力 | 状态 |
|---|---|
| ACL（AccessKey + Signature、topic/group、IP/CIDR、热更新） | ✅ |
| Remoting TLS / gRPC TLS（证书热轮换） | ✅ |
| `/metrics` Prometheus、`/stats`、`/raft/state`、`/version`、`/health`、`/ready` | ✅ |
| Trace（4.9.8 模型、trace topic、`/traces/view`） | ✅ |
| 慢请求日志（`MQ_SLOW_SEND_LOG_MS`）与 SEND 阶段指标 | ✅ |
| Docker/compose/k8s/native 部署资产 | ✅ 单机与 Docker 三节点已验证 |

## 3. 快速开始

### 3.1 Docker Compose（推荐）

```bash
docker build -f deploy/Dockerfile -t mq-rust:1.0.0 .
docker compose -f deploy/docker-compose.lite.yml up -d   # namesrv + broker + 3×TC
```

完整拓扑（含 RocketMQ 对照与 Prometheus/Grafana）见 `deploy/docker-compose.yml`。

### 3.2 本地原生（Windows / PowerShell）

```powershell
cargo build --release -p mq-namesrv -p mq-broker -p mq-tc
powershell -ExecutionPolicy Bypass -File deploy/native/start-mq-rust.ps1   # 单机栈
powershell -ExecutionPolicy Bypass -File deploy/native/start-tc-cluster.ps1 # 三节点 TC
powershell -ExecutionPolicy Bypass -File deploy/native/stop-mq-rust.ps1
```

### 3.3 手工启动（Linux 示例）

```bash
target/release/mq-namesrv --listen 127.0.0.1:9877 --broker-addr 127.0.0.1:10921
target/release/mq-broker --listen 127.0.0.1:10921 --namesrv 127.0.0.1:9877 \
  --store-root /data/mq --queues 4 --metrics-listen 127.0.0.1:9090 --admin-listen 127.0.0.1:9091
target/release/mq-tc --id 1 --raft-listen 127.0.0.1:19301 --api-listen 127.0.0.1:19401 \
  --data-dir /data/tc-1 --peers 1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303
```

验证：`curl -s http://127.0.0.1:9091/version`、`curl -s http://127.0.0.1:9091/health`。

### 3.4 官方 SDK 互通

```bash
scripts/sdk-smoke.sh 4x    # 4.9.8 Remoting 收发
scripts/sdk-smoke.sh 5x    # 5.x gRPC Simple/Push/Retry/DLQ
```

## 4. 配置

Broker 支持 `--config-file broker.properties` 或命令行参数（完整列表见 `mq-broker --help`）。常用：

| 参数 | 说明 |
|---|---|
| `--listen` / `--namesrv` | Broker 监听地址 / NameServer 地址 |
| `--store-root` / `--queues` | 数据目录 / 默认队列数 |
| `--flush-interval-ms` / `--flush-disk-type sync` | 异步刷盘间隔 / 同步刷盘（p999 与吞吐的取舍） |
| `--group-commit` | 同步刷盘下的组提交 |
| `--commitlog-shards` / `--commitlog-segment-bytes` | CommitLog 分片与段大小 |
| `--commitlog-format rocketmq` | 直接读取 4.9.8 commitlog/consumequeue |
| `--lazy-startup` | 跳过启动回放（配合 checkpoint） |
| `--tc-url` / `--tc-reconcile-ms` | TC 地址列表 / 对账周期 |
| `--metrics-listen` / `--admin-listen` | 指标 / 管理端点 |
| `--promote-to` / `--sync-replicate` | 主从切换 / 同步复制 ACK |
| `--retain-messages` / `--retain-bytes` / `--retain-max-age-ms` | 保留策略 |

常用环境变量：

| 变量 | 说明 |
|---|---|
| `MQ_TOKIO_WORKERS` | tokio worker 数（默认 `min(4, cores)`） |
| `MQ_SOCKET_SNDBUF` / `MQ_SOCKET_RCVBUF` | 监听 socket 缓冲（默认内核自动调优，基准测试中手工设置更慢） |
| `MQ_MAX_INFLIGHT_SENDS` / `MQ_LOCK_TIMEOUT_MS` | 并发与锁超时保护 |
| `MQ_LONG_POLL_MAX_MS` / `MQ_SEND_WAIT_APPLIED=0` | 长轮询上限 / 不等待 apply |
| `MQ_FLUSH_TIMEOUT_MS` | 同步刷盘超时（默认 5000ms） |
| `MQ_SLOW_SEND_LOG_MS` | SEND 慢请求日志阈值 |
| `MQ_GRPC_LONG_POLL_MS` / `MQ_GRPC_CLIENT_TTL_MS` / `MQ_GRPC_FIFO_GROUPS` / `MQ_GRPC_ACL_FILE` | gRPC 行为与 ACL |
| `MQ_RAFT_FSYNC=0` / `MQ_RAFT_SNAPSHOT_INTERVAL_SECS` / `MQ_RAFT_HEARTBEAT_MS` | Raft 持久化与节奏（测试用） |

调优要点见 [docs/46-系统调优清单](docs/46-系统调优清单.md) 与 [docs/45-客户端并发与吞吐](docs/45-客户端并发与吞吐.md)。

## 5. 运维端点

管理端口（`--admin-listen`）与指标端口（`--metrics-listen`）：

| 端点 | 用途 |
|---|---|
| `GET /version` | `{"service":"mq-broker","version":"1.0.0"}` |
| `GET /health` / `GET /ready` | 存活 / 就绪（可接 Raft 领导权） |
| `GET /stats` | Broker 统计、topic 明细、消费统计 |
| `GET /replica` | 复制/ACK 状态 |
| `GET /raft/state` | Raft 应用阶段、读写计数、索引拆分 |
| `GET /metrics` | Prometheus 指标 |
| `POST /checkpoint` / `POST /abort` / `/abort/clear` | checkpoint / fail-stop 清理 |
| `GET/POST /tx/...`、`POST /inbox/{group}/{msg_id}` | 事务人工干预 / 幂等 Inbox |
| `POST /fence`、`GET/POST /controller/...` | 栅栏与 Controller |
| `GET /index/query`、`/traces*` | 索引查询 / 轨迹 |
| `POST /snapshot`、`/compact`、`GET /config` | 快照、压缩、运行配置 |

## 6. 测试与验收

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                 # 361 passed

scripts/acceptance.sh                  # quick：gate + sdk4 + sdk5 + sdk_lazy + admin_smoke
scripts/acceptance.sh full             # + migrate_100k
scripts/acceptance.sh docker           # + docker_raft（三节点 + 故障切换）
```

压测与工具：

```bash
scripts/bench-mqrust.sh  <port> send 1024 20000 4 --async   # 需 BIN_DIR=target/release
scripts/bench-rocketmq.sh <port> send 1024 20000 4 --async  # 同类对照
cargo run --release -p mq-broker --bin bench-store -- --store-root /tmp/bs --messages 100000 --batch 64
cargo run --release -p mq-broker --bin migrate-4x -- --help
tools/netprobe/  # TFO 抓包、io_uring 探测（C，需 gcc）
tools/java-matrix/run-matrix.sh   # 官方 4.9.8 Java 客户端功能矩阵
tools/java-matrix5/run-matrix.sh  # 官方 5.2.2 Java 客户端功能矩阵（gRPC/TLS）
target/release/mq-loadgen --broker ADDR --topic T --connections 16 --pipeline 64 --count 200000  # Rust 低开销压力发生器
target/release/mq-loadgen --mode pull --broker ADDR --topic T --pull-batch 32 --pull-requests 2000  # 拉取侧压力测试
```

bench 脚本默认 `--retry-times 0`，两侧同口径；性能结果记录在 [docs/39](docs/39-性能对标结果.md)。

## 7. 性能（release）

| 指标 | mq-rust | RocketMQ 4.9.8 | 说明 |
|---|---|---|---|
| 异步发送（同批中位） | **17,123 TPS** | 15,049 | R929，4 线程 20k（R943 复测 14,145 vs 10,644，+32.9%） |
| 同步发送（同批中位） | **8,065 TPS** | 5,056 | R907；p99 约 1/3 |
| 消费（20s/批 100） | **978 TPS** | 984 | 客户端节奏受限，基本一致 |
| lazy 启动（1M 消息） | **22 ms** | — | 默认回放约 36s |
| p999（默认 flush） | 5–17 ms | 7–13 ms | flush 200ms→43ms；2000ms→3.5ms |
| 同步刷盘 | 113 TPS（group-commit 215） | — | 零丢失场景 |

> 数字来自单机 WSL/回环、4 连接；宿主负载会显著影响绝对值（R943 复测异步 14,145 vs 10,644，仍 +32.9%），只能同批比较。

## 8. 兼容性与已知限制

| 项 | 现状 |
|---|---|
| 4.9.8 管理码 | 随轮次逐步补齐；300/309/221–223 等依赖拓扑的语义仍未实现（[docs/36](docs/36-最终验收审计.md) §6） |
| 5.x gRPC | Messaging 17 + Admin 16 已覆盖并通过官方 4 类客户端冒烟；POP、LiteTopic、TimerWheel 未见实现 |
| Kubernetes 多节点 | 未验证（registry/containerd 环境限制）；Docker 三节点 + 故障切换已验证 |
| 长跑 SLO | 4C WSL/HDD 下 600s 的 failed ≤1%、p99 ≤10s 未达标；不宣称 5 万 TPS |
| lazy 启动 | 22ms 仅 lazy 路径；默认仍全量回放；checkpoint 不会让快照快于回放 |
| 4.9.8 `index/` | 槽链语义不兼容，不复用，按 key 查询走扫描回退 |
| 版本 | `1.0.0`（判定与运维事项见 [docs/32](docs/32-1.0-checklist.md)） |

## 9. 目录结构

```text
crates/
  mq-common/        错误、配置、消息模型
  mq-protocol/      Remoting 帧、命令、编解码、gRPC proto
  mq-store/         CommitLog / ConsumeQueue / 索引
  mq-broker/        Broker、存储编排、事务/延时/转发、gRPC、admin
  mq-namesrv/       NameServer（注册/心跳/动态路由）
  mq-tc/            TC Raft（TCP + WAL + snapshot）
  mq-raft/          Raft 核心（openraft 集成、快照、磁盘）
  mq-txn/ mq-client/ mq-observability/
tests/compat/       Java SDK 兼容测试
tools/              mq-bench（官方客户端压测）、netprobe
deploy/             Dockerfile / compose / native / k8s
scripts/            验收、压测、迁移、文档门禁
docs/               设计、对标、验收与轮次记录
diagrams/           PlantUML / PNG
```

## 10. 文档

| 文档 | 内容 |
|---|---|
| [00-项目总览](docs/00-项目总览.md) / [06-技术架构](docs/06-技术架构.md) | 目标、边界、分层 |
| [20-交付索引](docs/20-交付索引.md) | 全部交付物索引 |
| [33-对标复评与实施计划](docs/33-对标复评与实施计划.md) | 1:1 差距、里程碑、验收状态 |
| [36-最终验收审计](docs/36-最终验收审计.md) | 测试基线、SDK/集群证据、门槛对照 |
| [39-性能对标结果](docs/39-性能对标结果.md) / [42-整体性能指标](docs/42-整体性能指标.md) | release 基线与对标细节 |
| [43-优化结论表](docs/43-优化结论表.md) | 保留/回退的优化一览 |
| [45-客户端并发与吞吐](docs/45-客户端并发与吞吐.md) / [46-系统调优清单](docs/46-系统调优清单.md) | 客户端与系统调优结论 |
| [47-monoio 评估](docs/47-monoio评估.md) / [48-文档一致性核对](docs/48-文档一致性核对.md) | 运行时评估与版本一致性 |
| [49-历史轮次索引](docs/49-历史轮次索引.md) | R1–R943 逐轮记录（旧版 README 大表） |
| [50-4.9.8 功能差异复核](docs/50-4.9.8功能差异复核.md) | 95 个 4.9.8 请求码的覆盖与剩余差异 |
| [51-Java 客户端功能矩阵](docs/51-Java客户端功能矩阵.md) | 官方 4.9.8 客户端 **27 场景全绿**（3 次稳定，修复 10 个缺陷） |
| [52-5.x 客户端功能矩阵](docs/52-5.x客户端功能矩阵.md) | 官方 5.2.2 客户端 **7 场景全绿** + 吞吐基线 |
| [53-性能基准与优化](docs/53-性能基准与优化.md) | 干净环境基准、阶段分解与 A/B 结论 |
| [54-性能瓶颈复核](docs/54-性能瓶颈复核.md) | broker CPU 口径：16.8k 时 0.44 核、26µs/条；上限在客户端 |

## 11. 历史与边界

R1–R571 打基础（协议/存储/事务/HA/客户端）；R571–R717 对标 4.9.8/5.x 并补管理面；R718–R880 存储格式、迁移、容器与性能；R881–R1002 异步优化、系统调优、版本与文档一致性、README 重写、4.9.8 差异复核。逐轮证据见 [docs/49](docs/49-历史轮次索引.md) 与 `docs/rounds/`。

本项目已按 docs/32 的四项门槛发布 **1.0.0**（3×600s 长跑、3 节点 kind、required anti-affinity、PVC + 杀 broker 追平均有本环境证据）。发布说明需记录两个运维事项：broker readiness 使用 TCP 10921（`/ready` 仅用于 leader 感知探针）；集群性能模式需显式设置 `MQ_RAFT_FSYNC_INTERVAL_MS=10`，默认持久化模式约 70 sync TPS。
