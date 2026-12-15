# Broker DLedger 模式实施规划（2.3）

> 版本：2.2.0 GA 之后；目标：让 `mq-broker` 支持 5.5.1 的
> `enableDLegerCommitLog` 语义，用 DLedger wire 复制 CommitLog。
> 前置事实见 [docs/80](80-DLedger-wire实施规划.md)、[docs/81](81-DLedger客户端联调记录.md)。

## 1. 5.5.1 行为要点

- Broker 配置：`enableDLegerCommitLog`、`dLegerGroup`、`dLegerPeers`、
  `dLegerSelfId`、`dLegerListenPort`；
- `DLedgerCommitLog` 把 CommitLog 写入交给 DLedgerServer（按 group/peers 选主），
  只有 leader 接受 APPEND，follower 通过 PUSH 复制；
- 写入成功后 broker 的 HA/注册逻辑使用 DLedger 选出的 master；
- 读取（GET）从 DLedger 已提交 entries 还原 CommitLog 记录。

## 2. 与 mq-rust 现有组件映射

| 5.5.1 | mq-rust 现状 |
|---|---|
| DLedgerServer（Remoting + JSON） | mq-controller Remoting dispatcher（2.2.0，APPEND/GET/PUSH 已对齐） |
| DLedger 持久日志 | `RaftNode` + `ServiceSnapshot`（2.2.0 已持久化） |
| Broker CommitLog 写入 | `mq-store` CommitLog / `mq-raft` MessageRaft |
| 选主 | `ControllerState` / `RaftNode`（HTTP + DLedger wire） |

## 3. 实施步骤

1. **Broker 配置**（已完成）：`--enable-dledger`、`--dledger-group`、
   `--dledger-peers`、`--dledger-self-id`、`--dledger-listen`；peers 接受
   `id@addr` 或 `id-addr`；`--enable-dledger` 必须配 `--dledger-listen`，与
   `--raft-listen` 互斥，self-id 必须在 peers 中（退出码 2，测试覆盖）。
   `--config-file` 支持 RocketMQ 键：`enableDLegerCommitLog`、`dLegerGroup`、
   `dLegerPeers`、`dLegerSelfId`、`dLegerListenPort`；未给端口时用
   `listenPort + 1`，监听主机取 `brokerIP1`；`dl_commitlog_properties` e2e 验证
   配置文件启用后 SEND 成功、DLedger 端点（listenPort+1）响应 HEARTBEAT。
2. **嵌入式 DLedger endpoint**（已完成）：启用时 broker 启动 mq-controller
   Remoting dispatcher，注册/选举自身并回答 HEARTBEAT/APPEND/GET
   （`broker_dledger_mode` 测试覆盖）；与 `--raft-listen` 的二选一互斥仍待加。
3. **CommitLog 路由**（已完成写入路径）：启用 DLedger 时 broker SEND 只走 DLedger
   APPEND，不再本地 append，等待 applier 把 entry 写入 store（`broker_dledger_mode`
   用真实 Producer 覆盖）；
   APPEND 校验 localId 与当前 leader，无 leader 或非 leader 返回 DLedger 404
   （测试覆盖 slave 清除 leader → 404、重新 master → 200）；follower 在本地
   endpoint 返回 404 时按 `--dledger-leader-id/--dledger-leader-addr` 转发到 leader
   （两 broker `dledger_follower` e2e 覆盖）；`serve_remoting_with_applier` 已把
   接受的 APPEND base64 解码为 StoredMessage 写入 broker 本地 store，follower e2e
   通过 leader `/stats` 验证 leader store 已出现该 topic；follower 后台以 GET 从
   leader 拉取 entries 并写入本地 store（e2e 验证 leader 直发消息最终出现在
   follower `/stats`）；leader 接受 APPEND 后向 peers PUSH，follower 应用并写入
   store（两 broker `dledger_push` e2e）；GET 的 entry body 改为单层 base64。
4. **恢复与切换**（持久化已完成）：broker endpoint 使用
   `ControllerService::persistent(<store>/dledger-<group>.json)`，重启后恢复
   Raft 日志与 term/voted-for；`dl_persistence` e2e 验证重启后 GET 仍能读到
   entry；选主切换时 follower 停止接受写入并返回 NOT_LEADER(305)。
5. **Broker 注册**（已完成）：启用 DLedger 时注册循环改用 `dledger_leader`
   标志（endpoint 选举自身后置位），未成为 leader 前不注册 namesrv；
   raft 模式仍使用 `raft_enabled`/`raft_leader`。
6. **兼容测试**：
   - 真实 DLedger 客户端 APPEND/GET（已有）；
   - 3 broker + namesrv 的 DLedger 集群：发消息 → 复制 → 重启 follower → 追平；
   - leader 宕机后新 leader 接受写入；
   - RocketMQ broker 以 DLedger 模式连接 namesrv/controller（可选）。

## 4. 验收

- `--enable-dledger` 三节点集群写入 100% 成功，follower 追平；
- leader 切换后新 leader 写入成功、旧 leader 写入返回 NOT_LEADER；
- 消息读取与本地 commitlog 模式一致；
- 性能：DLedger 模式下 sync/async 不低于文件模式 60%（单机 3 节点）。

## 5. 风险

- CommitLog 记录格式是 RocketMQ 帧格式，DLedger entry body 需原样透传；
- DLedger entry index/pos 与本地物理 offset 的映射需要稳定；
- 选主切换必须与 namesrv 注册/注销严格同步，避免双 master 写入。
