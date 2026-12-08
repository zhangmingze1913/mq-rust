# MQ-rust 高可用 / 复制 / 控制器 / 部署 审计

> 审计对象：`F:\DSH-code\mq-rust`（审计时工作区版本为 `0.1.0`；R939 起统一为 `0.9.0-rc.1`，与 tag/文档/镜像一致）
> 审计时间：2026-12
> 审计原则：**以当前代码为准**。`docs/26`、`docs/27`、`docs/31`、`docs/raft-restart-notes.md` 只作线索，凡与代码冲突处一律以代码为准并在文中标出。
> 证据格式：`文件:行号`（行号为审计时实际读到的行）。凡代码中无法确认的，显式标 **未验证**。

---

## 0. 结论摘要（TL;DR）

1. **mq-rust 的 HA 是"openraft 消息日志复制 + namesrv 静态路由"的自研组合，不是 DLedger，也不是 Controller 模式。** `mq-broker/src/controller.rs:1-4` 自述 "It is not the DLedger Controller RPC protocol"；namesrv 的 controller 只是 `controller.json` 文件（`mq-namesrv/src/controller.rs:8-27`），无 Raft、无选举、单实例。
2. **"Controller 模式"的协议形状有了，语义没有。** `getNextBrokerId` / `applyBrokerId` / `syncStateSet` / `epoch` 都有 HTTP 端点（`mq-namesrv/src/server.rs:229-289`），但没有 **MasterEpoch / SyncStateSet epoch** 的区分、没有 **EpochFile**（每个 epoch 的起始位点）、没有 **旧主主动 fence + 截断**。名字相同、语义不等价，**不能与 RocketMQ Controller 混部**。
3. **部署层没有一条 HA 路径被真正接线。** `deploy/` 全部清单里 `--controller-url`、`--fence-url`、`--replica-listen`、`--leader-lease`、`--sync-replicate` 命中数为 **0**（见 §3.3 核查命令）。k8s 的 3 副本 broker 只是"3 个都在 apply 同一条 Raft 日志的常备机"，故障切换靠 raft leader 每 500ms POST `/broker/{addr}` 改 namesrv 路由（`mq-broker/src/server.rs:313-339`）。
4. **RPO 不为 0 的根因是缺 fsync。** Raft 日志写入只做 `write_all + flush`，不 `sync_all`（`mq-raft/src/disk.rs:233-262`），且 `IOFlushed` 在写完写缓存即回调（`mq-raft/src/disk.rs:367-375`）；TC 的持久日志同样，`persist` 后立刻 `callback.io_completed(Ok(()))`（`mq-tc/src/log.rs:137-154`）。进程崩溃安全，**宿主掉电不安全**。
5. **快照追赶是断的。** `RaftNetworkV2::full_snapshot` 直接返回 `Unreachable("snapshot transfer not enabled")`（`mq-raft/src/lib.rs:728-740`），TC 侧更是 `unimplemented!()`（`mq-tc/src/lib.rs:117-127`），而 release profile 是 `panic = "abort"`（`Cargo.toml:37-40`）→ 一旦 follower 落后到需要装快照，broker 追不平、TC 直接整进程 abort。
6. **仓库自己记录的事故与上述根因吻合**：`deploy/k8s/README.md:65-66` "Deleting `mq-rust-broker-0` in kind left it at 1000 messages while the other replicas had 1280 (R498 … unresolved)"，`1000` 正是 `SNAPSHOT_TAIL_MESSAGES`（`mq-raft/src/lib.rs:168`）。§4 给出代码级机制解释。

---

## 1. HA 能力矩阵

判定口径：✅ 语义对齐可用；🟡 部分实现/语义弱化；❌ 缺失；⚠️ 已实现但有明确缺陷。

### 1.1 复制与提交

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 复制载体 | DLedger 模式把 commitlog 交给 DLedger（Raft）复制；Controller 模式仍由 broker 主从复制 + controller 管主 | 自研 `mq-raft`：把"一条消息"编码成 `MessageCommand`，作为 openraft 日志 `ClientRequest.status`（`B64:` 前缀 + bincode + base64）复制，状态机 apply 时再回写本地 CommitLog | 🟡 形似而实质不同：Raft 复制的是"消息流"，不是 commitlog 字节流 | `mq-raft/src/lib.rs:50-111`（`MessageCommand`/`encode_command`）、`mq-broker/src/main.rs:609-648`（batch/single applier 调 `store.append_batch`/`append`） |
| 提交条件 | DLedger quorum 落盘后 commit；主从 SYNC_MASTER 等 slave 的 commitlog max offset | openraft quorum 通过即 commit（`client_write` 返回），本地 CommitLog 由 apply 异步回写；client 侧用 `wait_applied` 兜底 | ⚠️ 提交点与"消息可被消费"点分离，中间存在可见性窗口 | `mq-broker/src/server.rs:694-715`（`raft.write` + `wait_applied`）、`mq-raft/src/lib.rs:1191-1211` |
| 日志持久化 | DLedger 有 flush 策略（可配置刷盘） | `write_records` 只 `write_all + flush`，**无 `sync_all`**；`IOFlushed::noop()` 用于回放 | ❌ 掉电会丢"已提交"日志 | `mq-raft/src/disk.rs:233-262`、`mq-raft/src/disk.rs:215-219`、`mq-raft/src/lib.rs:339-376` |
| 日志文件锁 | 单进程独占 | `fs2::try_lock_exclusive`（第二个实例打不开） | ✅ | `mq-raft/src/disk.rs:153-170`、测试 `mq-raft/src/disk.rs:430-453` |
| 日志损坏处理 | 严格校验 + 拒绝启动 | 反序列化失败即 **截断该记录及之后所有内容** | ⚠️ 静默丢尾（升级/结构变更时会被当成"损坏"） | `mq-raft/src/disk.rs:186-208`、`mq-raft/src/disk.rs:194-200` |
| 日志保留/压缩 | 按文件+时间/大小滚动删除 | openraft `LogsSinceLast(50000)` + `max_in_snapshot_log_to_keep=1_000_000` | ⚠️ 默认几乎不 purge：磁盘上是"CommitLog 一份 + Raft 日志一份"，百万条后才开始回收 | `mq-raft/src/lib.rs:1001-1005`、`mq-raft/src/lib.rs:1007` |
| 批量复制 | 批量 append | `RaftCommand::Batch` + `max_payload_entries=32` + `purge_batch_size=16` | ✅ | `mq-raft/src/lib.rs:65-91`、`mq-raft/src/lib.rs:1006-1007`、`mq-broker/src/server.rs:852-866` |

### 1.2 选举、切换与 fence

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 主选举 | DLedger 内部 Raft 选举；Controller 模式由 controller 的 `electMaster` 在 SyncStateSet 内选主 | openraft leader 选举（`heartbeat=1000ms`、`election 5000~10000ms`） | 🟡 能选，但**无人参与"谁有资格当主"**（不看同步位点） | `mq-raft/src/lib.rs:992-1000`、`mq-raft/src/lib.rs:1086-1092` |
| 路由切换 | namesrv 由 broker 定时 register/heartbeat 维护，client 拿 brokerAddrs（0=主，1..=从） | namesrv 路由是**单地址静态字段**；只有 raft leader 每 500ms `POST /broker/{advertise}` 覆盖 | 🟡 能切，但无多 broker 路由表、无从节点 | `mq-namesrv/src/server.rs:322-362`、`mq-broker/src/server.rs:313-339`、`mq-namesrv/src/server.rs:428-441` |
| 旧主 fence | Controller 模式：controller 提高 masterEpoch，旧主收到 register 响应后自我下线并截断；DLedger 模式由 Raft 日志覆盖 | 两条可选路径：①broker 轮询 namesrv `GET /`，`fenced = route != advertise \|\| epoch < last_epoch`（`--fence-url`）；②namesrv `--fence-notify` 主动 POST `/fence` 给 broker | ⚠️ 机制存在但**默认不启用**，且不带截断动作；`epoch` 只是 namesrv 内存计数器 + 本地文件 | `mq-broker/src/main.rs:323-351`（`337` 判定式）、`mq-broker/src/admin.rs:151-180`、`mq-namesrv/src/server.rs:112-127`、`mq-namesrv/src/server.rs:333-343` |
| fence 覆盖面 | 停写 + 宕机式拒绝 | `read_only` 只拦 `SEND_MESSAGE / SEND_MESSAGE_V2 / SEND_BATCH_MESSAGE / END_TRANSACTION`；gRPC 写路径**完全绕过** | ❌ 有旁路 | `mq-broker/src/server.rs:462-475`、`mq-broker/src/grpc.rs:94-136` |
| 解除 fence | 只有 controller 能给新主授时 | `POST /controller/unfence` 直接 `read_only=false`（任意持有 admin token 的调用方） | ⚠️ 运维口子 | `mq-broker/src/admin.rs:428-430` |
| leader 租约 | Controller `electMaster` + broker 心跳 | 可选 `--leader-lease`：broker 每 `ttl/2` 去 TC `GET /lease` 抢租约，非持有者 `read_only=true`；连续 3 次失败也置只读 | 🟡 思路正确，但 candidate 默认值是 `--broker-id` 字符串 `"broker-a"`，多副本会同名 | `mq-broker/src/server.rs:239-311`（`284`、`303-305`）、`mq-broker/src/main.rs:717-741`、`mq-broker/src/main.rs:139-140` |
| MasterEpoch | Controller 下发单调 `masterEpoch`，broker 持久化并在注册时上报 | 只有 namesrv 的 `epoch`（内存自增，重启回 1 或 route_file 值）；broker 侧 `fence_epoch` 文件只做本地单调比较 | ❌ 无 masterEpoch 语义（无法向对端/客户端证明谁是"新主"） | `mq-namesrv/src/main.rs:48-61`、`mq-namesrv/src/main.rs:70`、`mq-broker/src/main.rs:327-345` |
| SyncStateSet | Controller 维护 SyncStateSet + `syncStateSetEpoch`，变更走 `alterSyncStateSet` | `sync_state_set` 就是"发过心跳的地址列表"（register 即入集合） | ❌ 语义不等价：不反映"已同步到哪个位点" | `mq-broker/src/controller.rs:107-111`、`mq-namesrv/src/controller.rs:50-56`、`mq-namesrv/src/server.rs:278-289` |
| EpochFile | 每个 broker 记录 (epoch, startOffset)，切主后据此截断 commitlog | **不存在**（全仓库无 EpochFile/startOffset 概念） | ❌ 无 | 全局检索 `EpochFile` 无命中；截断只有 `rebuild_log`（compaction 用，`mq-broker/src/store.rs:474-484`） |

### 1.3 主从复制 / 截断 / 读扩散

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 复制端口 | 独立 HA 端口（默认 10912），主从长连接 + max offset 握手 | 自研裸 TCP：`--replica-listen`（主）/`--replica-of`（从），4 字节长度 + `StoredMessage` | 🟡 可用但非 RocketMQ HA 协议 | `mq-broker/src/main.rs:355-405`、`mq-broker/src/store.rs:1882-1894` |
| ASYNC / SYNC | `brokerRole=ASYNC_MASTER/SYNC_MASTER`，SYNC 等从节点 ack | `--sync-replicate` + `--replica-quorum`，等待"**从上次 append 以来收到的 ack 帧数** ≥ quorum" | ⚠️ 计数而非位点：旧 ack 可满足新消息的 quorum | `mq-broker/src/store.rs:1678-1693`（`1687`）、`mq-broker/src/store.rs:1813-1827`（只累加 `replica_ack_events`） |
| 从节点位点回报 | 从节点上报 commitlog max offset，主节点据此判断同步 | 从节点回的是本地计数 `acked`（`main.rs` 里 `acked += 1` 后回写 8 字节），与 commitlog offset 无关 | ❌ 无位点语义 | `mq-broker/src/main.rs:388-393`、`mq-broker/src/store.rs:1823` |
| 截断对齐 | DLedger 模式下 follower 以 Raft 日志为准覆盖；Controller 模式用 EpochFile 截断 | 重连时主节点 `replay_to` **从头全量重放**，从节点 `store.append` 逐条落盘；仅靠 (topic,msg_id) 内存去重兜底 | ❌ 无 offset 协商/截断；队列 offset 由各自分配，可能分叉 | `mq-broker/src/store.rs:1862-1880`、`mq-broker/src/main.rs:388-390`、`mq-broker/src/store.rs:1511-1532` |
| 从节点读 | `slaveReadEnable`，client 可按 brokerId=1 拉取 | 无角色、无 brokerId=1、namesrv 只回一个地址 | ❌ | `mq-namesrv/src/server.rs:432-441`、`mq-broker/src/server.rs:1160-1172`（`brokerId=0` 硬编码）、`mq-broker/src/server.rs:1173-1194`（`brokerAddrs:{"0":addr}`） |
| 角色模型 | Master/Slave 显式配置 | `mq_common::BrokerRole{AsyncMaster,SyncMaster,Slave}` 存在但**运行期未使用**（broker 用的是 `server::BrokerConfig`） | ❌ 脚手架 | `crates/mq-common/src/lib.rs:100-114`、`crates/mq-broker/src/lib.rs:3`、`mq-broker/src/main.rs:693-715` |

### 1.4 快照 / 追赶 / 成员变更

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| 快照内容 | DLedger 快照 = 日志索引（不含业务数据） | 状态机快照 = 消息列表；**默认只存最后 1000 条**（`MQ_SNAPSHOT_FULL=1` 才全量） | ⚠️ 快照即"业务数据"，且有界截断 | `mq-raft/src/lib.rs:168`、`mq-raft/src/lib.rs:558-616`（`567-577`） |
| 快照传输 | DLedger 支持 follower 安装快照 | `full_snapshot` 返回 `Unreachable("snapshot transfer not enabled")` | ❌ 未实现 | `mq-raft/src/lib.rs:728-740` |
| 新节点加入 | Controller `registerBroker` → SyncStateSet → 追日志/快照 | 有 `/raft/add`：`add_learner` + `change_membership`（最多重试 100×100ms） | 🟡 能加，但只能在"leader 未 purge 到需要快照"的窗口内成功 | `mq-raft/src/lib.rs:1126-1147`、`mq-broker/src/admin.rs:605-643`、`deploy/k8s/scale-raft.sh:58-62` |
| 移除节点 | Controller 剔除 + 旧节点停服 | `/raft/remove` → `ChangeMembers::ReplaceAllVoters`（最多重试 100×100ms） | ✅ 逻辑存在（缩容后的 PVC 清理/路由刷新见 §3.1） | `mq-raft/src/lib.rs:1149-1178`、`mq-broker/src/admin.rs:644-675` |
| follower 追平 | 从 leader 拉日志/快照 | 落后节点靠 leader 的 append；一旦 leader 已 purge，永远追不平 | ⚠️ 见 R2 | `mq-raft/src/lib.rs:1001-1005` + `728-740` |
| TC 快照 | — | builder 有（`build_snapshot`），但 `install_snapshot` 的传输通道 `unimplemented!()` | ❌ 且会 abort 进程 | `mq-tc/src/lib.rs:117-127`、`mq-tc/src/state.rs:182-247`、`Cargo.toml:37-40` |

### 1.5 名字服务 / 控制器高可用

| 能力 | RocketMQ 做法 | mq-rust 现状 | 判定 | 证据 |
|---|---|---|---|---|
| namesrv 自身 HA | 多 namesrv 无状态，client 轮询任一台 | 单实例 Deployment（replicas: 1），无 leader 选举、无状态复制；状态是内存 `broker_addr + epoch` | ❌ SPOF | `deploy/k8s/mq-rust.yaml:19-25`、`deploy/k8s/raft3.yaml:22-28`、`mq-namesrv/src/server.rs:19-38` |
| namesrv 状态持久化 | 无状态 | ①路由可落 `--route_file`（需显式配置，所有清单都**没配**）；②controller 状态落 `--controller-file`，默认 `./controller.json`（容器内相对路径、无 PVC） | ⚠️ 重启丢 controller 状态 | `mq-namesrv/src/main.rs:32-35`、`mq-namesrv/src/server.rs:344-357`、`deploy/k8s/*.yaml` 无 `--controller-file`/`--route-file`/PVC |
| Controller 高可用 | DLedgerController / RaftController 三副本 Raft，状态机复制 | controller = namesrv admin HTTP + 单个 JSON 文件；并发写无锁（`load→改→save`） | ❌ 无 HA，且多实例会互相覆盖 | `mq-namesrv/src/controller.rs:29-44`、`mq-namesrv/src/server.rs:177-191` |
| controller 活性判定 | 心跳 TTL + SyncStateSet | 心跳时间戳**基本不落盘**：只在 master/epoch/sync_state_set/leaders 变化时才 save | ⚠️ `alive()` 读到的是陈旧心跳，TTL 过后会判"全死" | `mq-namesrv/src/server.rs:179-191`、`mq-namesrv/src/controller.rs:46-68` |
| brokerId 分配 | controller `getNextBrokerId` + `applyBrokerId`（带 registerCode 防重） | 有同名 HTTP 接口 + registerCode 校验；broker 侧 5 次重试 + `.broker.meta`/`.broker.meta.temp` 原子提升 | ✅ 形状对齐（但 deploy 未接线） | `mq-namesrv/src/controller.rs:98-146`、`mq-broker/src/main.rs:221-250`、`mq-broker/src/controller.rs:16-64` |
| broker 注册 | `registerBroker(brokerName, brokerId, clusterName, masterEpoch…)` | broker 每 `--controller-heartbeat-ms`（默认 30s）POST `/controller/heartbeat?addr=&leader=`；namesrv 回 `fenced/epoch/syncStateSet`，broker 写 `controller-view.json` | 🟡 有形状，无 masterEpoch、无 SyncStateSet 变更下发 | `mq-broker/src/main.rs:251-278`、`mq-namesrv/src/server.rs:153-206`、`mq-broker/src/admin.rs:276-305` |
| 事务协调器 HA | 事务消息回查由 broker 承担，无独立 TC | 独立 `mq-tc`（openraft 3 副本）承载 tx 状态、broker 侧 outbox + 回查 | 🟡 自研组件，可用但见 R3/R8/R15 | `mq-tc/src/lib.rs:174-281`、`mq-broker/src/tc_outbox.rs:64-117`、`mq-broker/src/main.rs:507-555` |

### 1.6 RTO / RPO / 脑裂（设计推导，未实测）

| 指标 | RocketMQ 参考 | mq-rust（代码推导） | 证据 |
|---|---|---|---|
| RTO（主挂→可写） | DLedger：选举超时量级（亚秒~数秒）；Controller 模式：controller 选主 + 注册，通常数秒 | 选举 5~10s（随机） + leader 发布路由 ≤500ms + client 路由缓存刷新 ≈ **5.5~11s** | `mq-raft/src/lib.rs:993-1000`、`mq-broker/src/server.rs:336` |
| RPO（进程崩溃） | 0（Raft 落盘） | 0（日志在磁盘，进程崩溃不丢） | `mq-raft/src/disk.rs:233-262` |
| RPO（宿主掉电） | 0（DLedger 可配刷盘） | **>0**：无 fsync，页缓存中的已提交日志可丢 | `mq-raft/src/disk.rs:233-262`、`mq-tc/src/log.rs:55-62` |
| RPO（重启后状态机） | 0 | 观测到副本间 `messages` 出现 1000 vs 1280 的差（R498），机制见 §4-R2 | `deploy/k8s/README.md:60-66`（Known gaps）、`mq-raft/src/lib.rs:266-299` |
| 脑裂（双主写） | Controller 模式靠 masterEpoch + fence；DLedger 靠 Raft 多数派 | 写路径统一走 `raft.write` → 非 leader 自动转发到 leader，**不会双写**；但 ①`--replica-of` 模式（无 Raft）切换靠 namesrv 单点、旧主不被强制下线；②`read_only` 不覆盖 gRPC/管理面 | `mq-raft/src/lib.rs:1213-1253`、`mq-broker/src/main.rs:370-405`、`mq-broker/src/grpc.rs:94-136` |

---

## 2. 与 RocketMQ DLedger / Controller 的兼容性结论

### 2.1 能不能"混部"（同一个 namesrv 集群里既跑 RocketMQ broker 又跑 mq-rust broker）

**不能。** 依据：

1. namesrv 的路由是**单 broker 静态地址**，`GET_ROUTEINFO_BY_TOPIC` 永远返回 `TopicRouteData::single_broker(state.cluster, state.broker_name, state.broker_addr, queues)`（`mq-namesrv/src/server.rs:428-441`），没有 brokerAddrTable 的多 broker 合并。
2. `REGISTER_BROKER` / `HEART_BEAT` 被**显式忽略**，注释写 "Static R1 route: accept heartbeats/registrations without mutating it"（`mq-namesrv/src/server.rs:479-484`）。RocketMQ broker 注册进来也不会形成路由。
3. RocketMQ broker 的注册报文里含 `brokerId / masterEpoch / syncStateSet` 等字段，mq-rust 侧没有解析与存储（`NameServerConfig` 只有 `broker_name/broker_addr/queues`，`mq-namesrv/src/server.rs:19-38`）。
4. `deploy/docker-compose.yml` 里两套 namesrv 是**并存**关系：RocketMQ 9876（`deploy/docker-compose.yml:6-11`）、mq-rust 9877（`deploy/docker-compose.yml:26-45`），互不感知。这是"同机共存"，不是"混部"。

### 2.2 能不能替换 RocketMQ 的 Broker（保留 RocketMQ 的 DLedger/Controller 集群）

**不能。** 缺的是协议而不是功能开关：

| 对端期望 | mq-rust 缺什么 | 证据 |
|---|---|---|
| namesrv 期望 broker 定时 register/heartbeat，带 brokerId(0/1)、HA 地址 | 只有一个地址；`GET_BROKER_CONFIG` 永远 `brokerId=0` | `mq-broker/src/server.rs:1160-1172` |
| 主从之间走 HA 协议（10912、max offset 握手、批量同步） | 自研 4 字节长度 + `StoredMessage` 裸流，无握手、无位点 | `mq-broker/src/store.rs:1882-1894`、`mq-broker/src/main.rs:370-405` |
| Controller 期望 `registerBroker(masterEpoch, syncStateSet)` 与 `electMaster` 响应驱动 broker 状态机 | controller 是 HTTP + JSON 文件，无 Raft；返回体只有 `fenced/epoch/syncStateSet/master` | `mq-namesrv/src/server.rs:153-206`、`mq-broker/src/controller.rs:1-4` |
| DLedger 期望 DLedger RPC（vote/append/heartbeat，自定义二进制协议）与 dledger 日志目录布局 | mq-raft 是 openraft + 自有 `MQB1/MQB2` 帧 | `mq-raft/src/lib.rs:632-666` |
| 客户端期望 brokerAddrs 里有 0/1 两行、能按 brokerId 选 | 只有 `{"0": addr}` | `mq-broker/src/server.rs:1173-1194` |

### 2.3 能不能替换"整个集群"（客户端视角，RocketMQ SDK 直连 mq-rust）

**部分可以**（这是项目当前实际达成的水位）：RocketMQ 4.9 的 Remoting 子集 + 单 broker 路由（`brokerId=0`）足以让 4.9 SDK 的单 broker 场景跑通（`deploy/native/README.md:41-42` 记录了 `RESULT received=15`、`TX RESULT commit=1`）。但：

- 不具备 RocketMQ 的**多 broker / 多队列分片路由**；
- 不具备 **slave 读**；
- 客户端拿不到 masterEpoch，**无法区分新旧主**（切换窗口内只能依赖连接失败重试）。

**一句话结论**：mq-rust 在单 broker 语义上"客户端兼容"，在 DLedger/Controller 语义上"协议不兼容、部署不兼容、故障语义不兼容"。混部与替换 Broker 均不可行；替换整集群仅适用于单 broker、可接受 RTO 5~11s 与掉电 RPO>0 的场景。

---

## 3. 部署清单核查表

### 3.1 `deploy/` 逐文件

| 文件 | 资源 / 内容 | 镜像 | 探针 | 存储 | 副本/HA | 主要缺陷 |
|---|---|---|---|---|---|---|
| `deploy/docker-compose.yml` | 9 服务：RocketMQ namesrv/broker(5.3.4)、mq-rust namesrv/broker、3×mq-tc、prometheus、grafana（`5-172`） | `apache/rocketmq:5.3.4`、`mq-rust:0.9.0-rc.1` | **无 healthcheck** | broker `mqdata:/data`、tc `tcdataN:/data/tc` | broker 1 副本 | ①namesrv `--broker-addr 127.0.0.1:10921`（`39-40`）在容器内指向自己，路由必错；②无 `restart:`/`deploy.resources`；③`mq-rust-tc-*` 的 `entrypoint` + `command` 首元素重复传 `/usr/local/bin/mq-tc`（`88`、`112`、`136`，被 `main.rs` 的 `_ => {}` 静默忽略，`mq-tc/src/main.rs:48`）；④RocketMQ 用 5.3.4 与"4.9 对标"叙事不一致 |
| `deploy/docker-compose.lite.yml` | 5 服务：mq-rust namesrv/broker + 3×TC（`3-76`） | `mq-rust:0.9.0-rc.1` | **无 healthcheck** | 同上 | 同上 | 同 ①（`14-15`）、②；③broker 同时映射 `9192:9091` 与 `9091:9091`（`45-49`）两个宿主端口到容器 9091 |
| `deploy/Dockerfile` | builder `rust:1.100-bookworm` → runtime `debian:bookworm-slim`，装 3 个二进制（`1-17`） | — | **无 HEALTHCHECK** | — | — | ①`rust:1.100-bookworm` 标签是否存在 **未验证**（Rust 1.100 尚未发布的时间线风险）；②运行时只装 `ca-certificates`（`10-11`）→ **镜像内没有 `bash`**，而 `deploy/k8s/scale-raft.sh:19-21,26-27` 依赖 `bash -c` + `/dev/tcp`；③root 运行、无 USER、无只读根文件系统；④`COPY deploy/native/broker.toml`（`15`）是**死配置**（broker 不读 toml，见 3.1 末尾） |
| `deploy/prometheus.yml` | 2 个 scrape job（`4-8`） | `prom/prometheus:latest` | — | — | — | `rocketmq-broker:10911` 不是 metrics 端口，抓取必然失败（无实际收益） |
| `deploy/grafana/**` | provisioning + 1 dashboard | `grafana/grafana:10.4.2` | — | `grafana-data` | — | 无 HA 相关内容（面板只覆盖单 broker） |
| `deploy/k8s/mq-rust.yaml` | **8 资源**：Namespace、namesrv Svc+Deployment、broker Svc+PVC+Deployment、tc Svc+StatefulSet | `mq-rust:latest` + `IfNotPresent`（`36`、`119`、`224`） | namesrv tcpSocket 9877（`52-61`）；broker `/health`（`149-159`）；tc 9191/19301（`239-248`） | broker 单 PVC 2Gi（`90-98`，RWO + `Recreate`）；tc `volumeClaimTemplates` 1Gi（`259-266`） | namesrv 1；broker 1；tc 3（`202`） | ①broker **单副本**，无 `--raft-*`/`--replica-*`/`--fence-*`/`--leader-lease`（`121-144`）→ 该清单下 HA 只有 TC 一层；②namesrv 无 admin/route/controller 文件挂载 → controller 状态随 Pod 丢失；③broker PVC 用 RWO + `strategy: Recreate`（`107-108`）→ 滚动升级必停机 |
| `deploy/k8s/raft3.yaml` | 5 资源：3 副本 broker StatefulSet + headless Svc + namesrv | `mq-rust:latest`（`39`、`116`） | broker `/health`（`147-168`） | `volumeClaimTemplates` 2Gi（`173-180`） | broker 3（`95`），preferred anti-affinity（`105-113`） | ①namesrv 路由写死到 `mq-rust-broker-1`（`52`），与"谁是 raft leader"无关，靠 leader 自己 POST 覆盖；②namesrv 单副本无持久化；③preferred 反亲和 → 2 台节点上可把 2 个 broker 挤到同一台；④无 PDB；⑤`--raft-snapshot-interval-secs` 用默认 60（`mq-broker/src/main.rs:159-160`），每 60s 一次快照 |
| `deploy/k8s/raft4.yaml` | 5 资源，4 副本 broker | 同上 | 同 raft3 | 2Gi | 4（`98`），preferred 反亲和（`108-116`） | ①namesrv **和** broker 都加了 `NET_ADMIN`（`41-43`、`121-123`），仅测试用 netem 需要，属最小权限违背；②4 副本 + 反亲和需 ≥4 节点，否则 Pending（`kind-4node.yaml` 才够） |
| `deploy/k8s/raft4-multi.yaml` | 4 副本，required 反亲和（`108-114`） | 同上 | 同上 | 2Gi | 4（`98`） | ①required 反亲和 + 4 副本，任何节点 <4 的集群直接不可调度；②同样 `NET_ADMIN`（`41-43`、`119-121`）；③与 raft4.yaml 的差异只有反亲和类型与 capability，重复维护 |
| `deploy/k8s/raft3-dynamic.yaml` | 3 副本（`100`），required 反亲和（`110-116`） | 同上 | 同上 | 2Gi | 3 | ①注释称 "peers already include node 4"（`1-2`），但 `PEERS` 只含 1~3（`129`）——文档与清单不一致（影响面小，`/raft/add` 自带 addr）；②required 反亲和 + 3 副本需 ≥3 节点 |
| `deploy/k8s/full-link-k3s.yaml` | 5 资源，3 副本 broker，`imagePullPolicy: Never`（`40`、`117`） | `mq-rust:latest` | 同 raft3 | 2Gi | 3 | 只适用于 `kind load` 的本地集群；其余同 raft3 |
| `deploy/k8s/kind-pv.yaml` | 3 个静态 hostPath PV（`1-52`），仅给 TC 的 `data-mq-rust-tc-{0,1,2}` 绑定 | — | — | 1Gi × 3，`Retain` | — | 只解决 TC；**broker 的 PVC 没有对应 PV**，无默认 StorageClass 时 broker 会 Pending。`kind-*` 集群默认有 `standard` SC，此文件通常多余 |
| `deploy/k8s/kind-2node.yaml` / `kind-3node.yaml` / `kind-4node.yaml` | kind 集群定义（control-plane + N worker） | — | — | — | — | 与 required 反亲和的清单组合时节点数必须匹配（2 节点跑 raft3-dynamic 必挂） |
| `deploy/k8s/scale-raft.sh` | 扩缩容 + `/raft/add`、`/raft/remove`（`1-72`） | — | — | — | — | ①依赖镜像内有 `bash` 与 `/dev/tcp`（`19-21`），但 Dockerfile 的 debian-slim **没有 bash** → 脚本在官方镜像内必然失败；②`remove` 分支用 `NODE=LAST+1`（`64-66`），即"缩到 N 后移除 N+1"，与 `sh scale-raft.sh remove 3` 的直觉参数易混淆；③leader 查找靠 `sed` 解析 `/raft/state`（`35`），字段变更即失效 |
| `deploy/k8s/DYNAMIC-SCALE.md` | 3→4→3 步骤（`1-42`） | — | — | — | — | 明确写了 "Tested with a mocked kubectl … not yet against a real cluster"（`41-42`） |
| `deploy/k8s/README.md` | 清单索引 + 验证记录（`1-66`） | — | — | — | — | 自述 3 个 known gaps：PVC 手工清理、namesrv 路由不自动刷新、**R498 副本 1000 vs 1280 未解决**，以及 "No NetworkPolicy/HPA/PDB" |
| `deploy/native/broker.toml` | `[broker] role="async_master" broker_id=0`、`[replication] mode="async" min_isr=1`（`1-30`） | — | — | — | — | **死配置**：全仓库无任何代码读取 `broker.toml`（检索无命中），且 `store.root = "G:/MQ_soft/mq-rust-data"` 硬编码 Windows 路径 |
| `deploy/native/namesrv.toml` | listen 9876 + cluster（`1-4`） | — | — | — | — | 同样无代码读取；9876 是 RocketMQ 端口，与原生脚本实际用的 19877（`start-mq-rust.ps1:12`）不一致 |
| `deploy/native/start-mq-rust.ps1` | 启 namesrv 19877 / tc 19191 / broker 20921（`19-46`） | — | 端口探测（`50-53`） | `G:\MQ_soft\mq-rust-native`（`7`） | **单 broker**，无 raft 参数 | 无 HA；Windows 路径硬编码 |
| `deploy/native/start-tc-cluster.ps1` | 3 节点 TC，raft 19301-19303（`10-22`） | — | `/leader` 探测（`24-28`） | `G:\MQ_soft\mq-rust-tc-cluster\node-*` | 3 | 三节点全在 127.0.0.1，仅本机验证 |
| `deploy/native/start-rocketmq.ps1` / `stop-*.ps1` | 起停 RocketMQ 与 mq-rust（对照用） | — | — | — | — | 与 HA 无关（对照环境） |
| `deploy/rocketmq/broker.conf` | RocketMQ `ASYNC_MASTER`、`brokerId=0`、`namesrvAddr=namesrv:9876`（`1-11`） | — | — | `/home/rocketmq/store` | 单 master | 用作"对标基线"，本身无 slave/HA 配置 |

### 3.2 `scripts/`（k8s / kind / kiri 相关）

| 文件 | 作用 | 核查结论 |
|---|---|---|
| `scripts/check-k8s-manifests.sh` / `.ps1` | 用 kubeconform 校验 6 个清单（`FILES=...`） | 只覆盖 `mq-rust.yaml raft3.yaml raft4.yaml raft4-multi.yaml raft3-dynamic.yaml full-link-k3s.yaml`；**不校验** `kind-*.yaml`、`kind-pv.yaml`。校验的是 schema，不是语义（例如 §3.1 的 `--broker-addr 127.0.0.1` 这类错误 kubeconform 发现不了）。依赖外部 kubeconform，未安装时 exit 2 |
| `scripts/test-k8s-scale.sh` | 用 mock `kubectl` 跑 `scale-raft.sh`（`1-45`） | 只验证"命令被发出"，`kubectl exec` 的真实失败（无 bash、无 leader）覆盖不到 |
| `scripts/build-kiri-image.ps1` | 在 Kiri（WSL）里 `docker build`（`1-30`） | 硬编码 `-Context /mnt/h/mq/mq-rust`、`unix:///var/lib/kiri-daemon/.kiri/run/docker.sock`；非通用 |
| `scripts/run-kiri-bench.ps1` | 等 3 broker 健康后跑 full-link（`1-70`） | 硬编码 `H:\mq\start-kiri.sh`（仓库内不存在）、`mq-rust-test:latest`；依赖宿主环境，**不可复现** |
| `scripts/sample-memory.sh`、`scripts/bench-600.sh`、`scripts/build-dist.ps1`、`scripts/run-tests.ps1`、`scripts/check-docs.ps1` | 与本审计范围无关（性能/构建/文档检查） | — |

### 3.3 关键核查：HA 参数在部署层的命中数

```text
controller-url   0 hits      replica-listen  0 hits      replica-of  0 hits
fence-url        0 hits      fence-notify    0 hits      leader-lease 0 hits
sync-replicate   0 hits      replica-quorum  0 hits      promote-to  0 hits
```

（对 `deploy/**.yaml|yml|ps1|toml|conf` 全量检索所得。）
→ **结论：`controller.rs`/`fence`/`replica`/`lease` 四条 HA 路径没有任何一个部署资产接线。** 部署层实际只有：①raft 三副本（raft3/raft4/raft3-dynamic/full-link-k3s），②TC 三副本（mq-rust.yaml）。"Controller 模式"和"主从复制"目前只存在于代码与手工参数里。

---

## 4. 差异 / 风险清单（按影响排序）

> 影响 = 数据正确性 × 触发概率 × 恢复难度。工作量：S ≤ 1 天，M ≈ 2–5 天，L ≥ 1 周。

| # | 级别 | 风险 | 证据 | 修复建议 | 工作量 |
|---|---|---|---|---|---|
| R1 | **P0** | Raft 日志 / TC 日志**不 fsync**：已 commit 的日志可能只在页缓存，宿主掉电丢数据；`IOFlushed` 也提前回调 | `mq-raft/src/disk.rs:233-262`（只有 `write_all`+`flush`）、`mq-raft/src/disk.rs:367-375`、`mq-tc/src/log.rs:55-62`、`mq-tc/src/log.rs:137-154`（`152` 先回调后返回） | 写入后 `file.sync_data()`（可加 `--raft-flush=sync\|batch` 开关，batch 用 1–5ms 组提交）；`io_completed` 移到 fsync 之后 | S |
| R2 | **P0** | **快照追赶断裂**：`full_snapshot` 未实现 + 快照只存尾部 1000 条 + `applied` 水位与快照内容分离（applied 文件可能领先快照），重启后不再回放 → 副本内存态永久落后（R498 的 1000 vs 1280） | `mq-raft/src/lib.rs:728-740`、`mq-raft/src/lib.rs:168`、`mq-raft/src/lib.rs:558-616`、`mq-raft/src/lib.rs:334-360`（applied 每 entry 写、500ms 节流）、`mq-raft/src/lib.rs:266-299`（优先级 meta > applied 文件 > 快照）、`deploy/k8s/README.md:65-66`（R498） | ①实现 `full_snapshot`（分块 + 校验和 + 断点续传）；②快照必须**整份**（含 base_count 之外的全部业务数据，或改为"快照=索引/位点，业务数据从 CommitLog 回放"）；③`applied` 只随快照推进，不要独立持久化；④新节点加入前先校验 `last_purged < 新节点 last_log` | L |
| R3 | **P0** | TC 的 `full_snapshot` 是 `unimplemented!()`，而 release 是 `panic="abort"` → 需要装快照的场景下 **TC 进程直接 abort**（不可恢复的崩溃循环） | `mq-tc/src/lib.rs:117-127`、`Cargo.toml:37-40` | 立即改为返回 `Err(StreamingError::Unreachable)`（与 mq-raft 一致）止血；再实现快照传输；`max_in_snapshot_log_to_keep: 2`（`mq-tc/src/lib.rs:185`）要放大到覆盖最长运维窗口 | S |
| R4 | **P1** | 主从复制语义错误：quorum 等的是"**ack 帧计数**"而非位点；`replay_to` 全量重放且无 offset 协商；从节点队列 offset 自行分配 → 切换后数据/位点可能分叉；`--sync-replicate` 默认关 | `mq-broker/src/store.rs:1678-1693`（`1687`）、`mq-broker/src/store.rs:1813-1827`、`mq-broker/src/store.rs:1862-1880`、`mq-broker/src/main.rs:388-393`、`mq-broker/src/main.rs:118-124`（默认 `sync_replicate=false`、`replica_quorum=1`） | 引入 `(max_physical_offset, max_queue_offset)` 握手；ack 回"已持久化到的 offset"，leader 等"指定 offset 被 quorum 确认"；重连按 offset 差量续传；位点不一致时截断 follower | L |
| R5 | **P1** | 部署层完全没有 HA 接线（controller/fence/replica/lease 命中 0），但 `deploy/k8s/raft3.yaml` 看上去像生产 HA 模板 → 使用者会误以为有 fence/自动切主 | §3.3；`deploy/k8s/raft3.yaml:124-141`（无任何 HA 参数） | 在 `raft3.yaml` 补 `--advertise`、`--fence-url`、`--namesrv-admin`（已有）、`--fence-notify`（namesrv 侧）、`--leader-lease`+`--tc-url`；或在 README 顶部显式声明"无 fence，仅 raft 复制" | S |
| R6 | **P1** | 旧主 fence 依赖可选轮询，且 fence 只拦 4 个 request code；**gRPC 写路径绕过 raft 和 read_only** → 存在绕过复制/绕过 fence 的写入 | `mq-broker/src/server.rs:462-475`、`mq-broker/src/grpc.rs:94-136` | gRPC 写路径接入 `config.raft` 与 `read_only`；`read_only` 改为在 `handle_command` 入口统一拦截写类 code（白名单式：只放行 PULL/QUERY/HEARTBEAT） | M |
| R7 | **P1** | namesrv 是单实例 + 内存态 + 无鉴权：任何 Pod 可 `POST /broker/{addr}` 改全局路由；`epoch` 只存内存（重启回 1/route_file），无 `route_file` 时重启丢路由 | `mq-namesrv/src/server.rs:322-362`、`mq-namesrv/src/main.rs:48-61`、`deploy/k8s/raft3.yaml:22-62`（无 PVC、无 `--route-file`、无 `--admin-token`） | ①所有清单加 `--admin-token`（`NameServerConfig.admin_token` 已支持，`mq-namesrv/src/server.rs:144-147`）；②`--route-file` 挂 PVC；③中期把 controller 状态迁到 TC/raft（复用 `mq-raft`）或至少多副本 + 共享存储 | M |
| R8 | **P1** | 事务 outbox 单 worker + 无上限重试：任一 tx 的 prepare/commit 永久失败会**阻塞后续所有事务**，且无 fsync | `mq-broker/src/tc_outbox.rs:89-106`（`loop { … sleep(200ms) }` 无上限）、`mq-broker/src/tc_outbox.rs:45-56` | 改为有界重试 + 死信队列；worker 池化/按 tx_id 分片；journal 加 fsync 与 compaction（文件注释已自认 `:8-9`） | M |
| R9 | **P1** | Raft 日志无界增长 + 每条消息双份（CommitLog + raft.log）：`max_in_snapshot_log_to_keep=1_000_000` 几乎不 purge；k8s PVC 仅 2Gi；无 retention、无磁盘水位保护（`broker.toml` 里的 `disk_max_used_ratio` 是死配置） | `mq-raft/src/lib.rs:1002-1005`、`deploy/k8s/raft3.yaml:173-180`（2Gi）、`deploy/k8s/*.yaml` 无 `--retain-*`、`deploy/native/broker.toml:13`（未被读取） | 把 keep 降到 10k 量级并配合 R2 的快照；清单加 `--retain-messages/--retain-bytes/--retain-max-age-ms`；实现磁盘水位守卫（接近上限停写并告警） | M |
| R10 | **P2** | 升级不兼容：Raft 日志/快照/RPC 全部 bincode 序列化 openraft 结构，无版本协商；结构一变会被 `disk.rs` 当"损坏"**静默截断** | `mq-raft/src/lib.rs:640`、`mq-raft/src/lib.rs:663`、`mq-raft/src/disk.rs:186-208`、`mq-raft/src/disk.rs:30-43` | 日志记录头加 magic+version；未知版本拒绝启动（不要截断）；RPC 握手带版本 | M |
| R11 | **P2** | Raft RPC 无鉴权 + 长度字段无上限（`vec![0u8; u32::MAX]`）→ 单连接即可打爆内存；另：每 RPC 新建 TCP 连接 | `mq-raft/src/lib.rs:847`、`mq-tc/src/tcp.rs:166`、`mq-raft/src/lib.rs:743-759` | 长度上限（如 64MiB）+ 帧头校验；Raft 端口加 mTLS/共享密钥；复用长连接 + 多路复用 | M |
| R12 | **P2** | `--leader-lease` 的 candidate 默认是 `"broker-a"` 字符串，多副本同名 → 所有副本都认为自己是 holder（租约失去排他性） | `mq-broker/src/main.rs:139-140`、`mq-broker/src/main.rs:733-739`、`mq-broker/src/server.rs:283-284` | candidate 用 `advertise`（唯一地址）；或强制要求 `--broker-id` 唯一并在启动时校验 | S |
| R13 | **P2** | 运维/探针失真：`/health` 恒 200，broker 的 readiness/liveness 只证明"进程在"；namesrv 只有 tcpSocket；TC readiness 在无 leader 时也可能通过（`wait_for_leader` 10s 后照样启动） | `mq-broker/src/admin.rs:766-767`、`deploy/k8s/raft3.yaml:147-168`、`mq-tc/src/lib.rs:356-363` | `/health` 分 `/health/live`（进程）与 `/health/ready`（raft 有 leader + 未 fenced）；readiness 用后者；TC 同样暴露 `ready = has_leader` | S |
| R14 | **P2** | namesrv controller 心跳**不落盘**（只在 master/epoch/leaders 变化时 save）→ `alive()` 用的是陈旧时间戳，故障时 `elect` 可能返回 None；多处 TTL 硬编码 10s（`admin.rs`）与 45s（`main.rs`）不一致 | `mq-namesrv/src/server.rs:179-191`、`mq-namesrv/src/controller.rs:37-44`、`mq-broker/src/admin.rs:375`、`mq-broker/src/admin.rs:383`、`mq-namesrv/src/main.rs:34-35` | heartbeat 时间戳单独持久化（或只存"last_seen 桶"）；TTL 统一走配置；每 N 次心跳强制 flush | M |
| R15 | **P2** | TC 的 Raft 日志是"单 JSON 全量重写"（`std::fs::write(tmp)+rename`，每次 append 全量序列化），规模一上来就是 O(n) 写放大，且无文件锁（同目录双进程会互踩） | `mq-tc/src/log.rs:26-32`、`mq-tc/src/log.rs:55-62`、`mq-tc/src/log.rs:137-154` | 改为分段追加 + 定期 compaction；加 `.lock`（可复用 `mq-raft` 的 fs2 方案） | M |
| R16 | **P2** | `Tc::start_tcp_wal`（非 `--data-dir` 路径）用 `MemLogStore`：Raft 日志不持久化，重启后 `initialize` 得到空日志但状态机 WAL 有历史 → 出现"状态比日志老"的不一致组合 | `mq-tc/src/lib.rs:193`、`mq-tc/src/lib.rs:321`、`mq-tc/src/lib.rs:211-215`、`mq-tc/src/lib.rs:344` | 删除/废弃该路径，强制持久日志；或在 `--wal` 模式下拒绝 3 副本 | S |
| R17 | **P3** | 部署资产缺陷：compose 的 `--broker-addr 127.0.0.1:10921`；镜像无 bash 导致 `scale-raft.sh` 失败；`rust:1.100` 标签可疑；`NET_ADMIN` 滥用；无 PDB/NetworkPolicy/HPA；`kind-pv.yaml` 不覆盖 broker PVC | `deploy/docker-compose.yml:39-40`、`deploy/docker-compose.lite.yml:14-15`、`deploy/Dockerfile:10-11`（+`scale-raft.sh:19`）、`deploy/Dockerfile:2`、`deploy/k8s/raft4.yaml:41-43,121-123`、`deploy/k8s/README.md:60-66`（known gaps）、`deploy/k8s/kind-pv.yaml:1-52` | 逐个修：`mq-rust-broker:10921`；镜像加 `bash`+`tini`+非 root；固定 `rust:1.8x` 或 `.toolchain` 版本；删 `NET_ADMIN`；补 PDB(3 副本 minAvailable=2) 与 NetworkPolicy | S |
| R18 | **P3** | 文档与代码不一致（会误导接手人）：`docs/27` 写"动态 add/remove 未实现"，代码已实现；`docs/26` 同样口径；`mq-tc/src/lib.rs:1-7` 的模块注释仍写"single Raft node / in-memory store / Multi-node networking 是下一步"，实际已有 TCP 多节点与持久日志 | `docs/27-动态加节点设计.md:3`、`docs/26-1.0-Raft与硬件阻塞.md`（"动态加节点…未实现"）、`mq-tc/src/lib.rs:1-7` 对比 `mq-tc/src/lib.rs:174-281` | 以代码为基准刷新 doc 26/27；TC 模块注释重写；`docs/31` 的 `messages` 语义说明保留（与代码一致） | S |

### 补充：R2 的代码级机制（用于复现/定位）

`deploy/k8s/README.md:65-66` 记录的 R498 现象（重启后 1000 vs 1280）在代码上可以这样解释（**推断，未实测**）：

1. 每 apply 一条 entry，`persist_applied` 会把 applied 水位写进 `raft.snapshot.applied`（`mq-raft/src/lib.rs:504`、`mq-raft/src/lib.rs:334-360`），节流 500ms，但**快照内容**（消息列表）只在 `build_snapshot` 时写（`mq-raft/src/lib.rs:362-399`）。
2. 重启时 `applied` 取值优先级是 `snapshot.meta.applied` → `.applied` 文件 → 快照内 applied（`mq-raft/src/lib.rs:282-286`）。`.applied` 可以领先快照内容。
3. 于是 openraft 认为"这些 entry 已 apply"，不再回放；而它们只存在于内存 `messages`（未落快照）→ 内存态回退到快照尾部 1000 条（`mq-raft/src/lib.rs:168`、`558-577`）。
4. 业务数据本身在 CommitLog 里（`store.append` 在 apply 时就落了盘），所以**消费不受影响**；但新节点/快照安装路径没有 CommitLog 回放（`mq-raft/src/lib.rs:513-546` 只恢复 `messages`），一旦走快照安装就是真实数据缺失。

修法：applied 水位与快照内容必须原子一致（同一文件、同一次原子 rename），并禁止 `.applied` 独立持久化。

---

## 5. 建议的下一步（≤8 条，按优先级）

1. **止血三件套（1–2 天）**：①`mq-tc` 的 `unimplemented!()` 改为返回 `Unreachable`（避免 abort）；②`/health` 拆 `live/ready`，readiness 反映 `has_leader && !fenced`；③`--leader-lease` 的 candidate 改用 `advertise`。→ 消掉 R3、R13、R12。
2. **持久性（S）**：Raft/TC 日志在 `io_completed` 前 `sync_data`（或组提交），并给日志记录加 magic+version、未知版本拒绝启动而不是截断。→ R1、R10。
3. **快照语义重做（L，最高价值）**：applied 与快照内容原子一致 + 实现 `full_snapshot` 分块传输 + 引入"新节点加入前的 `last_purged` 校验"。这是打通"动态加节点/落后追平"的唯一前置。→ R2。
4. **主从复制改位点语义（L）**：ack 携带 `persisted_offset`，leader 等"指定 offset 被 quorum 确认"；重连按 offset 差量 + follower 截断；默认 `--sync-replicate` 在 HA 清单中打开。→ R4。
5. **把 HA 参数写进部署（S）**：`raft3.yaml` 补 `--advertise/--fence-url/--namesrv-admin`，namesrv 补 `--admin-token/--route-file`+PVC，并加注释说明"无 fence 的边界"；修 compose 的 `127.0.0.1`、镜像补 bash、去 `NET_ADMIN`、加 PDB。→ R5、R7、R17。
6. **fence 面收敛（M）**：`read_only` 改为入口统一拦截写类 code，gRPC 写路径接入 raft+read_only，`/controller/unfence` 走审计与二次确认。→ R6。
7. **容量与运维（M）**：`max_in_snapshot_log_to_keep` 从 1e6 降到 1e4 量级；清单加 retention；实现磁盘水位守卫；补 `docs/` 的容量模型（raft 日志 + CommitLog 双份）。→ R9、R15。
8. **文档对齐（S）**：刷新 `docs/26/27`（动态加节点已实现）、`mq-tc/src/lib.rs:1-7` 的过时注释，并在根 README 与 `deploy/k8s/README.md` 明确声明"当前 HA = raft 消息日志复制，无 masterEpoch/EpochFile、无旧主截断、掉电 RPO>0"。→ R18。

---

## 附录 A：关键超时/容量参数（代码实测值）

| 参数 | 值 | 位置 |
|---|---|---|
| Raft heartbeat | 1000ms（`MQ_RAFT_HEARTBEAT_MS`） | `mq-raft/src/lib.rs:992` |
| Raft election min/max | 5000 / 10000ms（`MQ_RAFT_ELECTION_MIN_MS`/`MAX`，max 至少 min+1000） | `mq-raft/src/lib.rs:993-994` |
| Raft RPC 超时 | 5000ms（`MQ_RAFT_RPC_TIMEOUT_MS`） | `mq-raft/src/lib.rs:781-791` |
| Raft RPC 重试 | 同一 RPC 2 次（每次新建连接） | `mq-raft/src/lib.rs:746-771` |
| client_write 重试 | 20 次 × 50ms（leader 未知时） | `mq-raft/src/lib.rs:1213-1238` |
| 快照策略 | `LogsSinceLast(50000)` | `mq-raft/src/lib.rs:1001` |
| snapshot 后保留日志 | 1,000,000（`MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP`） | `mq-raft/src/lib.rs:1002-1005` |
| 批量上限 | `max_payload_entries=32`，`purge_batch_size=16` | `mq-raft/src/lib.rs:1006-1007` |
| 周期快照 | `--raft-snapshot-interval-secs` 默认 60（0=关） | `mq-broker/src/main.rs:159-160`、`mq-raft/src/lib.rs:1052-1076` |
| 快照尾部 | 1000 条；`MQ_SNAPSHOT_FULL=1` 全量 | `mq-raft/src/lib.rs:168`、`mq-raft/src/lib.rs:567` |
| 内存消息上限 | 50,000 条 | `mq-raft/src/lib.rs:171-179` |
| RPC 压缩 | `MQB2` = lz4，仅 `MQ_RAFT_RPC_LZ4=1` 且 ≥4096B | `mq-raft/src/lib.rs:632-655` |
| TC heartbeat / election | 500ms / 1500–3000ms（硬编码，无 env） | `mq-tc/src/lib.rs:182-192`、`mq-tc/src/lib.rs:237-247` |
| TC snapshot 后保留日志 | 2 | `mq-tc/src/lib.rs:185`、`mq-tc/src/lib.rs:240` |
| TC 等 leader | 50 × 200ms = 最多 10s，之后照样启动 | `mq-tc/src/lib.rs:356-363` |
| broker 心跳到 controller | 30s（`--controller-heartbeat-ms`，最小 500ms） | `mq-broker/src/main.rs:151-152`、`mq-broker/src/main.rs:212` |
| fence 轮询 | 5s（`--fence-interval-ms`，最小 500ms） | `mq-broker/src/main.rs:125-126`、`mq-broker/src/main.rs:326` |
| lease TTL | 5s（`--lease-ttl-ms`，最小 1000ms），每 ttl/2 续约 | `mq-broker/src/main.rs:143-144`、`mq-broker/src/server.rs:308` |
| 主从同步超时 | 1000ms（`--replica-timeout-ms`），quorum 默认 1 | `mq-broker/src/main.rs:121-124`、`mq-broker/src/store.rs:1683-1693` |
| namesrv controller TTL | 45s（`--controller-ttl-ms`，最小 1000ms） | `mq-namesrv/src/main.rs:34-35`、`mq-namesrv/src/main.rs:86` |
| namesrv 内部 hardcode TTL | 10_000ms（heartbeat/elect 响应里） | `mq-broker/src/admin.rs:375`、`mq-broker/src/admin.rs:383` |

## 附录 B：未验证项

| 项 | 原因 |
|---|---|
| `rust:1.100-bookworm` 镜像标签是否存在 | 未联网校验 Docker Hub；仅从 Dockerfile 读到 |
| Docker Compose / k8s 清单是否"实际跑通" | 仓库自述 `deploy/k8s/README.md:58` "No live cluster is used in this repository's CI"；本审计未部署 |
| RTO 5.5–11s | 由 `heartbeat/election/路由发布周期` 推导，**未实测** |
| R498（1000 vs 1280）的根因 | 代码级推断（§4 补充的机制），未在 kind 上复现 |
| `mq-tc` 三副本在 `max_in_snapshot_log_to_keep=2` 下的实际 purge 频率 | 依赖 openraft 运行时行为，未实测 |
| 各清单 PVC 在目标 StorageClass 下是否可绑定 | 依赖集群默认 SC，未验证 |
| 客户端（RocketMQ 4.9 SDK）在切换窗口内的行为 | mq-client / Java SDK 不在本次审计范围 |

---

## 附录 C：本次实际读取的文件清单

- 代码：`crates/mq-raft/src/{lib.rs,disk.rs}`、`crates/mq-tc/src/{lib.rs,log.rs,state.rs,tcp.rs,main.rs}`、`crates/mq-broker/src/{main.rs,controller.rs,tc.rs,tc_outbox.rs,server.rs,admin.rs,store.rs,grpc.rs,lib.rs}`、`crates/mq-namesrv/src/{controller.rs,server.rs,main.rs}`、`crates/mq-common/src/lib.rs`（局部）、`Cargo.toml`、各 crate 的 `Cargo.toml`、`rust-toolchain.toml`
- 部署：`deploy/` 共 30 个文件，逐个核查其中 27 个（`grafana/**` 3 个仅列目录，内容与本审计无关）：`docker-compose*.yml`、`Dockerfile`、`prometheus.yml`、`k8s/**`、`native/**`、`rocketmq/broker.conf`
- 脚本：`scripts/` 中 k8s/kind/kiri 相关 5 个（`check-k8s-manifests.{sh,ps1}`、`test-k8s-scale.sh`、`build-kiri-image.ps1`、`run-kiri-bench.ps1`）
- 参考文档（仅作线索）：`docs/26-1.0-Raft与硬件阻塞.md`、`docs/27-动态加节点设计.md`、`docs/31-raft-state-fields.md`、`docs/raft-restart-notes.md`、`deploy/k8s/README.md`、`deploy/k8s/DYNAMIC-SCALE.md`
