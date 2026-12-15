# DLedger Term 投票选主（2.6.0-dev）

> 已包含在 [2.6.0](90-2.6.0-发布说明.md)。

> 日期：2026-12-15；前置：[docs/87](87-DLedger-Quorum选主.md)（2.5 quorum 选主）。

## 1. 新增行为

在多数派选主基础上加入候选人的 DLedger VOTE 轮：

- 每个节点仍按存活 peer 中最小的 id 作为候选；
- **候选节点**在 `/elect` 前先发起 VOTE：
  - `term = max(state.epoch(), dledger_term) + 1`；
  - 向存活的其他 peer 发送 DLedger `VOTE`（code 51001），携带候选 `lastIndex`/`lastTerm`；
  - 只有 `voteResult == PASS` 才计入票数；投票方要求 `term >= 当前 term`、
    日志 up-to-date（候选 lastTerm 更高，或 lastTerm 相等且 lastIndex 不小于本地）
    且同 term 未投给其他候选；若响应携带更高 term，候选自动以更高 term 重试
    （最多 5 次）；
  - term/voted-for 由 `ControllerService` 持久化，重启后保持；
  - 自身一票 + 其他 PASS 票 `>= quorum` 才进行 `/register` + `/elect`；
  - 未达到多数派则本轮不选主，等待下一轮重试；
- 非候选节点沿用原逻辑把 leader 更新为最小存活 id；
- 全部 peer 仍使用 `epoch = state.epoch() + 1` 递增。

## 2. 测试

`dledger_auto_leader`（3 节点）在不改测试逻辑的前提下通过：
- a 候选需要 b/c 的 VOTE PASS，获得 2/3；
- a 退出后 b 候选，c VOTE PASS，b 接管；
- 连续 3 次 e2e 全部通过。

workspace：**444 passed / 0 failed**；clippy、docs gate。

## 3. 测试补充

- `dledger_votes_persist_and_reject_stale_terms`：term=2 投 b 后同 term 投 c 被拒、
  term=1 被拒；重新加载后 voted-for 保持，term=3 可改投 c；
- 3 节点故障切换 e2e 连续 5 次通过（包含从高 term 响应重试的路径）；
- workspace：**445 passed / 0 failed**。

## 4. 限制

- 候选仍固定为最小存活 id，非任意节点竞选；
- 2.8.0-dev 已启用日志 up-to-date 校验；落后候选需等待补追（docs/94）后再获票；
- 未实现完整的 Raft 选举超时/随机化与 leader lease。
