# DLedger Term 投票选主（2.6.0-dev）

> 日期：2026-12-15；前置：[docs/87](87-DLedger-Quorum选主.md)（2.5 quorum 选主）。

## 1. 新增行为

在多数派选主基础上加入候选人的 DLedger VOTE 轮：

- 每个节点仍按存活 peer 中最小的 id 作为候选；
- **候选节点**在 `/elect` 前先发起 VOTE：
  - `term = state.epoch() + 1`；
  - 向存活的其他 peer 发送 DLedger `VOTE`（code 51001）；
  - 只有 `voteResult == PASS` 才计入票数；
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

## 3. 限制

- VOTE handler 只按 `term >= state.epoch()` 授予 PASS，不持久化 voted-for；
- 未实现日志 up-to-date 比较；
- 候选仍固定为最小存活 id，非任意节点竞选；
- 后续 2.6 可把 term/voted-for 与日志索引写入 ControllerState。
