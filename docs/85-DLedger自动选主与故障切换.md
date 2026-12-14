# DLedger 自动选主与故障切换（2.4.0-dev）

> 已包含在 [2.4.0](86-2.4.0-发布说明.md)。

> 日期：2026-12-15；目标：在 broker DLedger 模式下按 peers 自动选出 leader，并在
> leader 退出后由下一个存活节点接管。前置：[docs/84](84-2.3.0-发布说明.md)。

## 1. 行为

- 新增 `--dledger-auto-leader`；
- 每个 broker 的 DLedger endpoint 每 300ms 探测 `--dledger-peers` 中的 peer：
  - 以 1s 超时做 TCP 连接探测；
  - 在存活 peer 中选 **id 字典序最小** 的节点为 leader；
  - 自身为 leader → `push=1`、`dledger_leader=true`；
  - 非自身 → 记录 `(leader_id, leader_addr)` 供 SEND 失败时转发，`push=0`；
- 选主通过 ControllerService `/register` + `/elect` 完成，epoch 递增；
- 选举线程与 Remoting endpoint 共享同一个 `Arc<Mutex<ControllerService>>`。

## 2. 修复过程

最初用固定 `epoch=1` 调用 `/elect`。当状态已有 leader=a、epoch=1 时切换到 b 的
elect 被拒绝（需要新 epoch），日志又打印了目标 `lowest` 而非实际 leader，导致
follower 看似“已选主”但 APPEND 仍返回 `leaderId=a` 的 404。改为
`epoch = state.epoch() + 1` 后切换成功；5 次重复运行全部通过。

## 3. 测试

`dledger_auto_leader`：
- 启动 a、b 两个 broker，均启用 `--enable-dledger --dledger-auto-leader`；
- 初始 a 为 leader（最小 id），通过 b 发送成功（follower 转发到 a）；
- 杀掉 a，等待选举；
- 通过 b 再次发送成功（b 接管 leader）。

workspace：**444 passed / 0 failed**；clippy、docs gate。

## 4. 限制

- 选主是“最小存活 id”的静态优先级，不基于 Raft term/quorum；
- leader 存活但网络分区时可能短暂脑裂（无多数派检查）；
- 探测基于 TCP 端口，未校验 DLedger term/index 一致性；
- 后续 2.4 可接入多轮投票、quorum 与 term，复用 mq-raft。
