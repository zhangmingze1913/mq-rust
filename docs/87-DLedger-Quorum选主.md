# DLedger 多数派（Quorum）选主（2.5.0-dev）

> 已包含在 [2.5.0](88-2.5.0-发布说明.md)。

> 日期：2026-12-15；前置：[docs/85](85-DLedger自动选主与故障切换.md)（2.4 静态优先级选主）。

## 1. 新增行为

在 `--dledger-auto-leader` 基础上加入多数派门槛：

- `quorum = peers.len() / 2 + 1`；
- 存活 peer 数 `< quorum`：
  - 清除当前 leader（`set_role(current, false)`）；
  - 自身不作为 leader（`dledger_leader=false`、`push=0`、转发目标清空）；
  - 不进行新选举；
- 存活 peer 数 `>= quorum`：
  - 在存活 peer 中选 id 最小者为 leader；
  - `/register` + `/elect`，`epoch = state.epoch() + 1`。

## 2. 测试

`dledger_auto_leader` 扩展为 3 节点：

1. a/b/c 三 broker 启用自动选主，a（最小 id）为 leader；
2. 通过 c 发送成功（follower 转发到 a）；
3. 杀掉 a；b、c 存活（2/3 ≥ quorum）；
4. 通过 c 再次发送成功（b 接管 leader）；
5. 重复 3 次全部通过。

workspace：**444 passed / 0 failed**；clippy、docs gate。

## 3. 限制

- 多数派仅基于 TCP 存活探测，未做 Raft 式的 term/日志一致性投票；
- epoch 只保证 Controller 状态切换单调，不等价于 leader term；
- 分区恢复后依赖最短 id 重新收敛，未实现日志追平校验。
