# MQ-rust

**中文** | [English](README.en.md)

> Rust 实现的消息中间件：兼容 **Apache RocketMQ 4.9.8 Remoting 协议与官方 Java SDK**，
> 同时提供 **5.x gRPC** 接口；内置 CommitLog/ConsumeQueue 存储、事务/延时/重试/顺序消息、
> **Broker Raft 三副本复制**、TC（事务协调）三副本、Kubernetes 部署资产与可观测性。

- **版本**：`2.19.164`（2.x GA，5.5.1 功能面见 [docs/286](docs/286-2.19.164-发布说明.md)；1.0.0 历史见 [docs/32](docs/32-1.0-checklist.md)）
- **测试**：`cargo test --workspace` → **471 passed / 0 failed**；fmt/clippy 干净
- **功能矩阵**：官方 4.9.8 Remoting **38/38**、5.5.1 Remoting **38/38**、5.2.2 gRPC **8/8**、5.5.1 gRPC 客户端 5.0.5 **8/8** (lite skipped on 5.0.5)
- **集群**：Broker Raft 三副本（日志/快照/组提交/连接复用）、仅 leader 注册 namesrv、
  故障切换无已确认消息丢失；kind 三节点 + required anti-affinity + PVC 追平已验证
- **验收**：`scripts/acceptance.sh quick|full|docker`；quick 含 gate、4.x/5.x SDK、lazy、admin smoke
- **性能（实体机原生分类型矩阵，2026-12-25，门槛 async>99k / sync>43k）**：
  Windows 10 Pro 实体机（8 逻辑 CPU / 15.73GB RAM），仅原生 mq-broker/mq-namesrv，
  无 WSL/Kiri/Docker；官方 Rust pin `4dc481dc`、1KiB、`batch_send`，异步16并发
  批量请求、同步单请求顺序await；每个单元格前清理store/log并重启：
  - NORMAL：异步保留batch64，3次112,974 / 112,084 / 112,775，中位
    **112,775 >99k**；同步改batch256，3次65,792 / 64,974 / 43,126，中位
    **64,974 >43k**（3/3次高于门槛，最差43,126刚过）；
  - 同步分类型最佳采样：MIXED 47,477(batch64)、FIFO 62,469(batch256)、
    PRIORITY 68,139(batch256)通过43k；DELAY最佳29,304(batch32)未达；
  - 异步分类型：MIXED 109,777(batch64)通过；FIFO c24/batch256三次
    101,475 / 98,972 / 102,080，中位 **101,475 >99k**；PRIORITY c24/batch256三次
    100,721 / 99,347 / 102,107，中位 **100,721 >99k**；两者均2/3次过门槛，
    按中位通过但各有1次低值；DELAY优化后异步55,363/54,841（均值55,102，基线53,156），
    同步28,985/27,467未证明改善，仍远低于99k/43k；
  - TRANSACTION半消息prepare deferred-fsync后异步7,036（基线294）、同步5,969（基线292），
    约23.9×/20.4×提升但仍低于99k/43k；LITE Go优化后中位28,790/27,322，均未达；
    LITE 2.19.164采用bind+LMQ影子的单次CommitLog写入与低分配shadow构造，
    相对基线27,210/25,773中位提升约5.8%/6.0%，三次原始值见docs/114 §21；
  - TRANSACTION只测prepare，不含commit/rollback；全部行failed=0；
  - 完整高门槛分表、失败数、batch延迟与API口径见
    [docs/286 §2](docs/286-2.19.164-发布说明.md)、[docs/114 §20](docs/114-多语言客户端验证.md)。
    业务代码更新为2.19.164（LITE、DELAY、TRANSACTION专项优化）；见docs/114 §21–§22。
- **历史 Kiri/WSL 干净复测**：2.19.154 采纳“保留 Remoting binary 响应编码”修复：此前协议层
  默认 binary，但连接层把响应强制改回请求类型，实际抵消了该优化。Kiri 四轮交错 A/B
  中候选每一轮 async/sync 均高于同轮 HEAD；候选 12 个样本中位 async **18,499** 对
  HEAD **15,229**（+21.5%），sync **6,732** 对 **6,337**（+6.2%），8 次套件 failed=0
  （见 [docs/117 §67](docs/117-gRPC并发CQ顺序与全链路压测.md)）。当前宿主降速下绝对值
  仍未达 sync>13k，当时目标保持 active（现已由实体机原生验收达成）；2.19.129 最佳干净标准套件历史值为 async 28,297 /
  sync 10,947。2.19.134 另采纳轻量 SEND 字段解析：移除每条消息对
  `producerGroup/defaultTopic/brokerName` 等未使用字段的克隆，服务端 parse 阶段
  约 2.90µs→1.98µs（-32%），4 个 fresh-VM 候选套件 failed=0；jemalloc 全局分配器
  候选无稳定收益并已回退。2.19.135 采纳 trace 快路径：事件名改为借用静态
  `Cow<'static, str>`，仅在 trace store 实际挂载后才加锁/持久化；fresh-VM 两轮中
  async 6 样本中位 20,679 对 20,492（+0.9%），sync 8,666 对 7,770（+11.5%），
  failed=0。2.19.136 隔离重测并发 SEND 调度与单趟字段遍历两项候选，均无收益并回退；
  2.19.137 确认需在 Windows 侧保持 `wsl -d kiri -- sleep` 客户端进程才能防止 Kiri
  引擎在长测中途自动休眠；2.19.138 隔离重测响应写合并候选，sync 两轮均低于对照，
  已回退；2.19.139 隔离重测共享 trace topic interner，async/sync 两轮均低于对照，
  已回退；2.19.140 隔离重测修正版响应写合并（单条零复制、仅在已有排队响应时合并），
  两轮仍无稳定双指标收益并已回退。2.19.142 采纳 `RemotingCommand.language` 的
  `Cow<'static, str>` 静态借用：每条请求解码与响应构造各去掉一次语言名字符串分配；
  合并 6 样本中位 async +6.1%、sync +5.7%，protocol 24 / broker lib 95 测试通过；
  2.19.143/2.19.144 端到端复查编码候选时受宿主窗口波动影响，未得到可靠吞吐结论；
  2.19.146 用确定性编码微基准测得每次 SEND 响应编码 155.29ns→44.36ns（约 -71%），
  采纳单缓冲 header 改动；2.19.147 进一步把完整帧直接写入同一 BytesMut，
  去掉 header Vec 分配与复制，编码 44.36ns→41.88ns（约 -5.6%），
  protocol 24 + client_e2e 1 tests 通过；2.19.148 将 SEND 的 topic/properties
  从解码后的 extFields BTreeMap 直接 move 入消息，去掉每消息两次 String 复制，
  protocol 25 / broker lib 95 / client_e2e 1 tests 通过；2.19.149 在 WSL 内存重置到
  7.7GB 后的干净窗口标准套件为 async 中位 26,969 / sync 8,576、failed=0，
  仍未稳定越过双门槛；2.19.150 为未启用 ACL 的 broker 增加 binary SEND 快速解码，
  直接构造字段并跳过通用 extFields BTreeMap，decode+字段提取微基准约
  1,053ns→280ns（约 -73.4%，3.76×），protocol 28 / broker lib 95 / client_e2e 1 /
  ACL 集成 3 tests 通过。
  2.19.151 将同一受限 fast 解码扩展到默认 JSON SEND：借用临时 header，字段值用
  `Cow<'a,str>` 避免为未转义 key/value 分配 String；JSON decode+字段提取微基准
  1,600.6ns→1,379.2ns（约 -13.8%），protocol 31 / broker lib 95 / client_e2e 1 /
  ACL 集成 3 tests 通过；2.19.152 将 JSON fast 的 extFields 从 BTreeMap 改为
  自定义反序列化的单个 `Vec<(&str,Cow<str>)>`，去掉约13个 map 节点分配，
  JSON decode+字段提取 1,379.2ns→1,113.0ns（约 -19.3%；相对原路径 -27.6%）；
  2.19.154 为 SEND 响应增加静态 key + Vec 的 fast_response_ext，`ext()`/binary 编码
  统一读取，避免3个 String key 与 BTreeMap 节点分配，响应构造微基准
  96.9ns→54.0ns（约 -44%）。
  2.19.133 以隔离构建重测 mmap、
  同线程 index-log 缓冲、单缓冲帧编码、
  inline writer 四项候选，均无稳定双指标收益并已回退；完整 WSL 重置后一次 2.19.132
  基线观察到 async 30,637 / sync 12,085，但随后宿主再次漂移，尚不能稳定越过双门槛
  （见 [docs/117 §68](docs/117-gRPC并发CQ顺序与全链路压测.md)）。
  Java 5.2.2 Perf5 同机对比（[docs/114](docs/114-多语言客户端验证.md)）：mq-rs send 4,679 / recv 1,914 TPS，
  官方 5.5.1 proxy send 2,312–2,345 / recv 657–690 TPS；历史 R929 同批对照与集群性能见 §8/docs/39
- **官方 GitHub Rust 客户端**：`apache/rocketmq-clients@4dc481d` 源码经 mq-rust 明文 gRPC
  完成 100/100 功能验证，并通过并发压力测试：20k/32 并发 send **10,198 TPS**、
  100k/64 并发 send **9,537 TPS**，两次接收全部唯一且 ACK 成功、failed=0
  （[docs/114 §8/§9](docs/114-多语言客户端验证.md)）；2.19.141 对累计业务代码
  2.19.135 重跑 20k/32 并发：send **13,063 TPS**、recv **4,393 TPS**，
  unique/ACK=20,000、failed=0，另一次标准套件 async 中位 25,536 / sync 9,264；
  2.19.145 对 2.19.142 业务代码重跑 100k/64 并发：send **12,271 TPS**
  （failed=0）、recv **2,699 TPS**（unique/ACK=100,000），`passed=true`；
  2.19.153 对累计 2.19.152 代码重跑 20k/32：send **13,422 TPS**、recv
  **4,325 TPS**，unique/ACK=20,000、failed=0。
- **官方 GitHub Go 客户端（实体机原生，历史门槛验收）**：`apache/rocketmq-clients` Go pin
  `4dc481dc` 对 Windows 原生编译的 2.19.156 server 做发送压力测试（客户端 GOGC=400、
  只读共享 Message/复用回调）；同步 40k/16 中位 **30,097 TPS > 25k**，异步
  100k/128 in-flight 中位 **36,310 TPS > 36k**，全部 failed=0
  （[docs/114 §15](docs/114-多语言客户端验证.md)）。
- **官方 GitHub Rust 客户端（2.19.158 历史40k/32k门槛验收）**：Rust pin `4dc481dc` 原生
  `Producer::batch_send`、BATCH_SIZE=32、1KiB；异步16并发批量请求中位 **98,135 TPS
  > 40k**，同步单请求顺序await中位 **43,360 TPS > 32k**，六次failed=0
  （[docs/114 §16](docs/114-多语言客户端验证.md)；明确是批量API口径）。
- **仓库**：`zhangmingze1913/mq-rust`（`main`），版本 `2.19.164`（tag/release `v2.19.164`）
- **当前事实源**：版本/测试数以本文件、[docs/20](docs/20-交付索引.md) 与最新发布说明为准；历史发布、审计、性能文档中的旧测试数/版本是当时快照。

---

## 1. 1.0 发布依据

| 门槛 | 结果 | 证据 |
|---|---|---|
| 固定 CPU 3×≥600s 长跑 | failed **0%**、p99 最大 **181ms**、leader_changes **0**、p999 237ms–1.36s | `scripts/raft-cluster-longrun.sh`，R999 |
| 3 节点 kind | 通过 | `deploy/k8s/kind-3node.yaml`，R1000 |
| anti-affinity 生效 | required：3 broker 分列 3 个节点 | R1000 |
| PVC + 杀 broker 追平 | 3×2Gi Bound；重启后 **5/5/5** | `scripts/k8s-kind-pvc.sh`，R1001 |
| 业务准确性 | failover 无已确认丢失、无副本重复消费；延迟/事务/刷盘链路演练通过 | R996–R999 |

> 门槛定义与逐轮记录见 [docs/32](docs/32-1.0-checklist.md) 与 `docs/rounds/R991–R1001`。

## 2. 架构

```text
Producer / Consumer（RocketMQ Java SDK 4.9.8 / 5.x gRPC）
        │ Remoting（4.9.8）              │ gRPC（5.x）
        ▼                                ▼
   mq-namesrv（注册/心跳/动态路由）   mq-broker（gRPC 服务）
        ▲ 仅 leader 注册
        │
   mq-broker ×3（Raft 组）
   ├─ mq-raft：raft.log / snapshot / 组提交 fsync / RPC 连接池
   ├─ apply → CommitLog（分片、CRC、恢复、4.9.8 格式直读）
   ├─ ConsumeQueue（持久化索引、冷读、分片）
   ├─ msgId / key 索引（index 日志，4.9.8 index/ 走扫描回退）
   ├─ Half / 延时 / 重试 WAL 与 SCHEDULE_TOPIC 语义
   ├─ consumer offset 持久化、Inbox 幂等消费
   ├─ 主从复制 / promote / 同步复制 ACK
   ├─ 定时 checkpoint / abort / purge / 保留策略
   └─ TC outbox / reconciliation
        │ HTTP
        ▼
   mq-tc ×3（openraft TCP + WAL + snapshot + 压缩）
```

设计细节：[00-项目总览](docs/00-项目总览.md)、[06-技术架构](docs/06-技术架构.md)、
[25-Raft日志复制设计](docs/25-Raft日志复制设计.md)、[31-raft-state 字段](docs/31-raft-state-fields.md)。

## 3. 核心能力

### 3.1 协议与客户端

| 能力 | 状态 |
|---|---|
| 4.9.8 Remoting（发送/拉取/心跳/位点/管理码） | ✅ 官方 Java SDK 互通；入站 92 个请求码均有处理 |
| 5.x gRPC Messaging / Admin | ✅ Messaging 17 + Admin 16（[覆盖矩阵](docs/34-5x-RPC覆盖矩阵.md)），官方 4 类客户端冒烟 |
| gRPC TLS / ACL / 长轮询 / FIFO 组 | ✅ |
| NameServer 动态路由（注册/心跳/路由查询） | ✅ 仅 Raft leader 注册，故障切换即时更新 |
| 307 请求代理（clientId 定向） | ✅ |
| 5.x Proxy（`mqproxy`，`crates/mq-proxy`） | ⏳ QueryRoute + 一元/Receive/Pull/Telemetry 转发；POP 待实现 |
| LiteTopic/LMQ | ⏳ `%LMQ%` 命名、订阅注册表、`LITE_SUBSCRIPTION_CTL`/`GET_LITE_GROUP_INFO`、LMQ 写入/读取（`LITE_PULL_MESSAGE`）、`POP_LITE_MESSAGE`/`ACK_LITE_MESSAGE`；事件分发待实现 |
| ACL 2.0 | ✅ `mq-auth` 策略模型 + `MQ_ACL2_FILE`（topic/group/Admin）；`MQ_ACL2_MTLS=1`（需 ACL 1.x 账户文件）时证书指纹作为 ACL2 主体 |
| POP 消费（Remoting 基础） | ⏳ `POP_MESSAGE`/`ACK_MESSAGE`/`CHANGE_MESSAGE_INVISIBLE_TIME` 已接入租约、`POP_CK`、顺序 POP、attempt 校验、批量确认（200151）、重投与 DLQ、后台 revive 调度（`MQ_POP_REVIVE_INTERVAL_MS`）、`setConsumeMode`（持久化到 broker-kv） |
| Rust 客户端 `mq-client` | ✅ 发送/拉取/路由缓存 |

### 3.2 消息语义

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
| 集群内延迟/事务语义（Raft apply） | ✅ R998 演练通过 |

### 3.3 存储

| 能力 | 状态 |
|---|---|
| CommitLog 分段、分片、CRC、恢复 | ✅ |
| ConsumeQueue 持久化 + 冷读 + 分段 | ✅ |
| 4.9.8 commitlog/consumequeue 直读（`--commitlog-format rocketmq`） | ✅ 真实样本 3/3 |
| `migrate-4x` 导入/导出、目录扫描 | ✅ |
| 保留策略（条数/字节/TTL）与段删除 | ✅ |
| 位点/元数据日志 + 周期压缩、checkpoint/abort | ✅ |
| lazy 启动（1M 消息 22ms，跳过回放） | ✅ 仅 lazy 路径，默认回放 |

### 3.4 高可用与复制

| 能力 | 状态 |
|---|---|
| Broker Raft 三副本（日志/快照/apply） | ✅ 三节点复制、leader 切换、follower 追平 |
| 仅 leader 注册 namesrv（避免副本重复消费） | ✅ R997/R998 |
| Raft 日志组提交、fsync 间隔模式、RPC 连接池 | ✅ R991–R995 |
| 选举默认 300ms 心跳 / 1.5–3s 选举（可覆盖） | ✅ R997 |
| TC 三节点 Raft（WAL/snapshot/压缩） | ✅ 多进程 + kill leader |
| Broker 主从复制、`--promote-to`、`--sync-replicate` ACK | ✅ |
| 路由 epoch / 事件栅栏 / fence token | ✅ |
| Raft 崩溃、失联、netns 双向分区演练 | ✅ `scripts/raft-*-smoke.sh` |
| Docker 三节点 + leader 故障切换 | ✅（`acceptance.sh docker`） |
| kind 三节点 + required anti-affinity + PVC 追平 | ✅ R1000/R1001 |
| 集群业务准确性（failover/延迟/事务/追平） | ✅ R996–R999 |

### 3.5 运维、安全与观测

| 能力 | 状态 |
|---|---|
| ACL（AccessKey + Signature、topic/group、IP/CIDR、热更新） | ✅ |
| Remoting TLS / gRPC TLS（证书热轮换） | ✅ |
| `/metrics` Prometheus、`/stats`、`/raft/state`、`/version`、`/health`、`/ready` | ✅ |
| Trace（4.9.8 模型、trace topic、`/traces/view`） | ✅ |
| 慢请求日志（`MQ_SLOW_SEND_LOG_MS`）与 SEND 阶段指标 | ✅ |
| Docker/compose/k8s/native 部署资产 | ✅ 单机、Docker 三节点、kind 三节点 |

## 4. 快速开始

### 4.1 Docker Compose

```bash
docker build -f deploy/Dockerfile -t mq-rust:2.19.164 .
docker compose -f deploy/docker-compose.lite.yml up -d   # namesrv + broker + 3×TC
```

完整拓扑（含 RocketMQ 对照与 Prometheus/Grafana）见 `deploy/docker-compose.yml`。

### 4.2 本地原生（Windows / PowerShell）

```powershell
cargo build --release -p mq-namesrv -p mq-broker -p mq-tc
powershell -ExecutionPolicy Bypass -File deploy/native/start-mq-rust.ps1   # 单机栈
powershell -ExecutionPolicy Bypass -File deploy/native/start-tc-cluster.ps1 # 三节点 TC
powershell -ExecutionPolicy Bypass -File deploy/native/stop-mq-rust.ps1
```

### 4.3 手工启动（Linux 单机）

```bash
target/release/mq-namesrv --listen 127.0.0.1:9877 --broker-addr 127.0.0.1:10921
target/release/mq-broker --listen 127.0.0.1:10921 --namesrv 127.0.0.1:9877 \
  --store-root /data/mq --queues 4 \
  --metrics-listen 127.0.0.1:9090 --admin-listen 127.0.0.1:9091
target/release/mq-tc --id 1 --raft-listen 127.0.0.1:19301 --api-listen 127.0.0.1:19416 \
  --data-dir /data/tc-1 --peers 1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303
```

### 4.4 三节点 Broker Raft 集群

```bash
# 每个节点使用相同的 peers 列表，raft-id 唯一；首个节点自动 bootstrap
for i in 1 2 3; do
  target/release/mq-broker \
    --listen 127.0.0.1:$((10920+i)) --advertise-addr 127.0.0.1:$((10920+i)) \
    --namesrv 127.0.0.1:9877 --broker-id broker-$i --cluster ClusterDemo \
    --store-root /data/broker-$i --queues 8 \
    --raft-id $i --raft-listen 127.0.0.1:$((19300+i)) \
    --raft-peers "1@127.0.0.1:19301,2@127.0.0.1:19302,3@127.0.0.1:19303" \
    --metrics-listen 127.0.0.1:$((19090+i)) --admin-listen 127.0.0.1:$((19400+i)) &
done
```

```bash
# 一键演练/压测（干净环境、自动清理）
scripts/raft-cluster-smoke.sh
scripts/raft-cluster-perf.sh 27100
scripts/raft-cluster-longrun.sh 29000 600
scripts/raft-cluster-failover-accuracy.sh 31000 20000
scripts/raft-cluster-follower-catchup.sh 34200 200
scripts/raft-cluster-business.sh 33200
```

性能模式（默认持久化模式较慢，见 §8）：

```bash
MQ_RAFT_FSYNC_INTERVAL_MS=10   # 每 10ms 刷盘；进程崩溃不丢，主机断电最多丢该窗口
```

### 4.5 kind 三节点与 PVC

```bash
kind create cluster --name mqrust --config deploy/k8s/kind-3node.yaml --image kindest/node:v1.29.0
docker build -f deploy/Dockerfile -t mq-rust:latest .     # 清单默认镜像名
kind load docker-image mq-rust:latest --name mqrust
# 3 副本需要 3 个可调度节点；kind 的 control-plane 默认带污点
kubectl taint nodes mqrust-control-plane node-role.kubernetes.io/control-plane-
kubectl apply -f deploy/k8s/raft3.yaml
scripts/k8s-kind-anti-affinity.sh   # 需要本地改为 required anti-affinity
scripts/k8s-kind-pvc.sh             # PVC + 杀 broker 追平
```

说明：
- `deploy/k8s/raft3.yaml` 默认 anti-affinity 为 preferred；严格"每节点 1 副本"可改为 required
  （验证脚本按 required 打补丁）；
- broker readiness 已使用 `tcpSocket: 10921`，follower 也会 Ready；`/ready` 为 leader-only 运维探针；
- PVC 使用集群默认 StorageClass（kind 为 local-path）。

### 4.6 官方 SDK 互通

```bash
scripts/sdk-smoke.sh 4x    # 4.9.8 Remoting 收发
scripts/sdk-smoke.sh 5x    # 5.x gRPC Simple/Push/Retry/DLQ
```

## 5. 配置

Broker 支持 `--config-file broker.properties` 或命令行参数（完整列表见 `mq-broker --help`）。

| 参数 | 说明 |
|---|---|
| `--listen` / `--namesrv` / `--advertise-addr` | 监听 / NameServer / 对外地址 |
| `--store-root` / `--queues` | 数据目录 / 默认队列数 |
| `--flush-interval-ms` / `--flush-disk-type sync` | 异步刷盘间隔 / 同步刷盘（p999 与吞吐的取舍） |
| `--group-commit` | 同步刷盘下的组提交 |
| `--commitlog-shards` / `--commitlog-segment-bytes` | CommitLog 分片与段大小 |
| `--commitlog-format rocketmq` | 直接读取 4.9.8 commitlog/consumequeue |
| `--lazy-startup` | 跳过启动回放（配合 checkpoint） |
| `--raft-id` / `--raft-listen` / `--raft-peers` | Broker Raft 节点 id、监听、peers 列表（启用集群复制） |
| `--raft-snapshot-interval-secs` | Raft 快照周期 |
| `--leader-lease` / `--namesrv-admin` | leader 租约、namesrv 管理地址（路由更新） |
| `--tc-url` / `--tc-reconcile-ms` | TC 地址列表 / 对账周期 |
| `--metrics-listen` / `--admin-listen` | 指标 / 管理端点 |
| `--promote-to` / `--sync-replicate` | 主从切换 / 同步复制 ACK |
| `--retain-messages` / `--retain-bytes` / `--retain-max-age-ms` | 保留策略 |

常用环境变量：

| 变量 | 说明 |
|---|---|
| `MQ_TOKIO_WORKERS` | tokio worker 数（默认 `min(4, cores)`） |
| `MQ_SOCKET_SNDBUF` / `MQ_SOCKET_RCVBUF` | 监听 socket 缓冲（默认内核自动调优） |
| `MQ_MAX_INFLIGHT_SENDS` / `MQ_LOCK_TIMEOUT_MS` | 并发与锁超时保护 |
| `MQ_LONG_POLL_MAX_MS` / `MQ_SEND_WAIT_APPLIED=0` | 长轮询上限 / 不等待 apply |
| `MQ_FLUSH_TIMEOUT_MS` / `MQ_SLOW_SEND_LOG_MS` | 同步刷盘超时 / SEND 慢请求日志阈值 |
| `MQ_GRPC_LONG_POLL_MS` / `MQ_GRPC_CLIENT_TTL_MS` / `MQ_GRPC_FIFO_GROUPS` / `MQ_GRPC_ACL_FILE` | gRPC 行为与 ACL |
| `MQ_RAFT_FSYNC_INTERVAL_MS` | Raft 日志异步刷盘窗口；`0`（默认）逐提交组提交，`10` 为推荐性能模式 |
| `MQ_RAFT_HEARTBEAT_MS` / `MQ_RAFT_ELECTION_MIN_MS` / `MQ_RAFT_ELECTION_MAX_MS` | Raft 心跳/选举（默认 300 / 1500 / 3000） |
| `MQ_RAFT_SNAPSHOT_INTERVAL_SECS` / `MQ_RAFT_FSYNC=0` | 快照周期 / 关闭 fsync（仅诊断） |
| `MQ_RAFT_COALESCE=1` + `MQ_RAFT_BATCH_WINDOW_US` / `MQ_RAFT_BATCH_MAX` | 客户端写合并（默认关闭；4 线程实测反而更慢） |

调优要点见 [docs/46-系统调优清单](docs/46-系统调优清单.md) 与 [docs/45-客户端并发与吞吐](docs/45-客户端并发与吞吐.md)。

## 6. 运维端点

管理端口（`--admin-listen`）与指标端口（`--metrics-listen`）：

| 端点 | 用途 |
|---|---|
| `GET /version` | `{"service":"mq-broker","version":"2.19.164"}` |
| `GET /health` / `GET /ready` | 存活 / 就绪（`/ready` 仅 leader 200） |
| `GET /stats` | Broker 统计、topic 明细、消费统计 |
| `GET /replica` | 复制/ACK 状态 |
| `GET /raft/state` | Raft 应用阶段、读写计数、RPC/连接/索引拆分 |
| `GET /metrics` | Prometheus 指标 |
| `POST /checkpoint` / `POST /abort` / `/abort/clear` | checkpoint / fail-stop 清理 |
| `GET/POST /tx/...`、`POST /inbox/{group}/{msg_id}` | 事务人工干预 / 幂等 Inbox |
| `POST /fence`、`GET/POST /controller/...` | 栅栏与 Controller |
| `GET /index/query`、`/traces*` | 索引查询（不带 key 时忽略 topic，且上限 1000）/ 轨迹 |
| `POST /snapshot`、`/compact`、`GET /config` | 快照、压缩、运行配置 |

## 7. 测试与验收

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace                 # 471 passed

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
tools/java-matrix/run-matrix.sh     # 官方 4.9.8 Java 客户端矩阵（38 场景）
tools/java-matrix5/run-matrix.sh    # 官方 5.2.2 Java 客户端矩阵（7 场景，gRPC/TLS）
target/release/mq-loadgen --broker ADDR --topic T --connections 16 --pipeline 64 --count 200000
target/release/mq-loadgen --mode pull --broker ADDR --topic T --pull-batch 32 --pull-requests 2000
```

集群演练脚本：

```text
scripts/raft-cluster-smoke.sh              三节点复制
scripts/raft-failover-smoke.sh             leader 故障切换
scripts/raft-freeze-smoke.sh               leader 冻结
scripts/raft-partition-smoke.sh / raft-netns-partition-smoke.sh   分区与恢复
scripts/raft-cluster-perf.sh               集群同步/异步 TPS 与 p999
scripts/raft-cluster-longrun.sh            固定核 ≥600s 长跑（failed/p99/p999/leader）
scripts/raft-cluster-failover-accuracy.sh  leader 被杀时的业务准确性
scripts/raft-cluster-follower-catchup.sh   follower 停机重启追平
scripts/raft-cluster-business.sh           集群延迟/事务语义
scripts/k8s-kind-anti-affinity.sh          kind required anti-affinity + leader 切换
scripts/k8s-kind-pvc.sh                    kind PVC + 杀 broker 追平
```

## 8. 性能（release，本环境测量）

单机（4 连接、WSL 回环，同批对比）：

| 指标 | mq-rust | RocketMQ 4.9.8 | 说明 |
|---|---|---|---|
| 异步发送（同批中位） | **17,123 TPS** | 15,049 | R929；R943 复测 14,145 vs 10,644（+32.9%） |
| 同步发送（同批中位） | **8,065 TPS** | 5,056 | R907；p99 约 1/3 |
| 消费（20s/批 100） | **978 TPS** | 984 | 客户端节奏受限 |
| lazy 启动（1M 消息） | **22 ms** | — | 默认回放约 36s |
| p999（默认 flush） | 5–17 ms | 7–13 ms | 刷盘间隔影响显著 |
| 同步刷盘 | 113 TPS（group-commit 215） | — | 零丢失场景 |

集群（3 broker + namesrv，固定核，性能模式 `MQ_RAFT_FSYNC_INTERVAL_MS=10`、coalesce 关闭）：

| 场景 | 结果 |
|---|---|
| Java 同步发送 | **419 TPS**，p50 7.4ms、p99 57ms、p999 223ms（R995） |
| loadgen 异步 | **2,416 TPS**（R995；连接池后） |
| 3×≥600s 长跑 | 95k/140k/135k 条，failed **0%**，p99 最大 **181ms**，p999 237ms–1.36s，leader_changes **0**，TPS 中位 269–416（R999） |
| 默认持久化模式 | sync ~70 TPS / async 672 TPS，p50 ~50ms、p99 ~164ms、p999 ~273ms |
| 诊断：`MQ_RAFT_FSYNC=0` | async 3,349 TPS（仅用于定位瓶颈，非生产配置） |

> 数字来自单机 WSL/回环与固定核短/长跑；宿主负载会显著影响绝对值，只能同批比较。
> p999 偶发尖峰（最高约 1.4s）与宿主写回相关，容量评估需留余量。

## 9. 兼容性与已知限制

| 项 | 现状 |
|---|---|
| 4.9.8 管理码 | 入站 92 个请求码均有处理；拓扑/方向的少数语义例外见 [docs/36](docs/36-最终验收审计.md) §6 |
| 5.x gRPC | Messaging 17 + Admin 16；官方 4 类客户端冒烟通过；POP、LiteTopic、TimerWheel 未实现 |
| 4.9.8 `index/` | 槽链语义不兼容，不复用；按 key 查询走扫描回退 |
| lazy 启动 | 22ms 仅 lazy 路径；默认全量回放；checkpoint 不快于回放 |
| 集群默认持久性/吞吐 | 默认 interval=0 持久化约 70 sync TPS；高性能需显式 10ms 刷盘窗口（主机断电最多丢该窗口） |
| p999 | 集群偶发 ≤1.4s 尖峰（写回抖动），未导致失败；长跑 p99 已达标 |
| Kubernetes | kind 三节点 + required anti-affinity + local-path PVC 已验证；生产请按集群 StorageClass 与 anti-affinity 策略调整 |
| 版本 | `2.19.164`（见 [docs/286](docs/286-2.19.164-发布说明.md)） |

## 10. 目录结构

```text
crates/
  mq-common/        错误、配置、消息模型
  mq-protocol/      Remoting 帧、命令、编解码、gRPC proto
  mq-store/         CommitLog / ConsumeQueue / 索引
  mq-broker/        Broker、存储编排、事务/延时/转发、gRPC、admin
  mq-namesrv/       NameServer（注册/心跳/动态路由）
  mq-tc/            TC Raft（TCP + WAL + snapshot）
  mq-raft/          Raft 核心（openraft 集成、快照、磁盘、RPC）
  mq-txn/ mq-client/ mq-observability/
tests/compat/       Java SDK 兼容测试
tools/              mq-bench、java-matrix、sdk-smoke、netprobe
deploy/             Dockerfile / compose / native / k8s
scripts/            验收、压测、迁移、集群演练、文档门禁
docs/               设计、对标、验收与轮次记录（docs/rounds/）
diagrams/           PlantUML / PNG
```

## 11. 文档

| 文档 | 内容 |
|---|---|
| [00-项目总览](docs/00-项目总览.md) / [06-技术架构](docs/06-技术架构.md) | 目标、边界、分层 |
| [20-交付索引](docs/20-交付索引.md) | 全部交付物索引 |
| [32-1.0 检查清单](docs/32-1.0-checklist.md) | 1.0 门槛、发布判定与运维事项 |
| [33-对标复评与实施计划](docs/33-对标复评与实施计划.md) | 1:1 差距、里程碑、验收状态 |
| [36-最终验收审计](docs/36-最终验收审计.md) | 测试基线、SDK/集群证据、管理码与限制 |
| [39-性能对标结果](docs/39-性能对标结果.md) / [42-整体性能指标](docs/42-整体性能指标.md) | release 基线与对标细节 |
| [43-优化结论表](docs/43-优化结论表.md) | 保留/回退的优化一览 |
| [45-客户端并发与吞吐](docs/45-客户端并发与吞吐.md) / [46-系统调优清单](docs/46-系统调优清单.md) | 客户端与系统调优结论 |
| [47-monoio 评估](docs/47-monoio评估.md) / [48-文档一致性核对](docs/48-文档一致性核对.md) | 运行时评估与版本一致性 |
| [49-历史轮次索引](docs/49-历史轮次索引.md) | 逐轮记录索引 |
| [50-4.9.8 功能差异复核](docs/50-4.9.8功能差异复核.md) | 4.9.8 请求码覆盖与差异 |
| [51-Java 客户端功能矩阵](docs/51-Java客户端功能矩阵.md) / [52-5.x 客户端功能矩阵](docs/52-5.x客户端功能矩阵.md) | 官方客户端矩阵与历史缺陷修复 |
| [53-性能基准与优化](docs/53-性能基准与优化.md) / [54-性能瓶颈复核](docs/54-性能瓶颈复核.md) | 干净环境基准、阶段分解与 A/B |
| [56-性能漂移与代码审查](docs/56-性能漂移与代码审查.md) | 测量方法、漂移分析与审查结论 |
| [57-RocketMQ 源码对比](docs/57-RocketMQ源码对比.md) | 4.9.8/5.x 命令、消费、心跳、校验对齐 |
| [60-核心代码导读](docs/60-核心代码导读.md) | 核心模块地图、关键不变量与中英文注释约定 |
| [63-RocketMQ 5.5.1 差距与 2.x 规划](docs/63-RocketMQ-5.5.1-差距与2.x规划.md) | 5.5.1 差距矩阵与 2.x 分阶段实施计划 |
| [17-运维手册](docs/17-运维手册.md) | 部署、升级、故障处理 |
| [61-1.0 交付说明](docs/61-1.0-交付说明.md) / [62-发布与交付流程](docs/62-发布与交付流程.md) | 交付物与验证、发布门禁与回滚 |

## 12. 历史与边界

R1–R571 打基础（协议/存储/事务/HA/客户端）；R571–R717 对标 4.9.8/5.x 并补管理面；
R718–R880 存储格式、迁移、容器与性能；R881–R1002 异步优化、集群复制/连接池、p999 调优、
业务准确性演练、kind/PVC 验证与 1.0 发布。逐轮证据见 `docs/rounds/` 与
[docs/49-历史轮次索引](docs/49-历史轮次索引.md)。

本项目已按 docs/32 的四项门槛发布 1.0.0，当前版本为 **2.19.164**（5.5.1 功能面见 [docs/286](docs/286-2.19.164-发布说明.md)）。1.0.0 的发布说明需记录两个运维事项：
broker readiness 使用 TCP 10921（`/ready` 仅用于 leader 感知探针）；
集群性能模式需显式设置 `MQ_RAFT_FSYNC_INTERVAL_MS=10`，默认持久化模式约 70 sync TPS。

## 13. 许可证

Apache License 2.0，见仓库根目录 `LICENSE`。
