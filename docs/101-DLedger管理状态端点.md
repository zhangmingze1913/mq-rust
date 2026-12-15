# DLedger 管理状态端点 `/dledger`（2.12.0-dev）

> 日期：2026-12-15；前置：2.11.0（docs/100）。

## 1. 行为

broker 管理端口新增 `GET /dledger`：

- 读取 `<store>/dledger-<group>.json`（`ControllerService` 持久化快照）；
- 返回摘要：
  - `enabled`、`file`；
  - `leader`、`epoch`（来自 controller 状态）；
  - `dledgerTerm`、`votedFor`；
  - `raftTerm`、`lastIndex`（日志长度）；
- 未启用/没有快照时返回 `{"enabled":false}`。

## 2. 测试

`dl_persistence` e2e 在首次发送后请求 `/dledger`，断言：
- `"enabled":true`；
- 响应包含 `"lastIndex"`。

workspace：**451 passed / 0 failed**；clippy、docs gate。

## 3. 限制

- 状态来自磁盘快照，非实时内存值（与最近一次持久化一致）；
- 未提供筛选多 DLedger group 的参数。
