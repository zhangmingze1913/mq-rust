# DLedger Leader Lease（2.11.0-dev）

> 日期：2026-12-15；前置：2.10.0（docs/98）；自动选主 + 多数派 VOTE。

## 1. 行为

- `--dledger-auto-leader` 下，endpoint 配置 `leaseMs=1500`；
- 选举线程每轮（300–499ms）在确认多数派存活后：
  - 自身为 leader → `renew_leader_lease(now + 1500)`；
  - 自身非 leader 或失去多数派 → 续期为 0（立即失效）；
- APPEND guard 在 leader/localId 匹配之外，还要求 `leader_lease_valid(now)`；
  租约失效返回 DLedger 404（NOT_LEADER），客户端会重试/转发；
- 静态选主模式不写 `leaseMs`，不启用该检查，保持原行为。

## 2. 测试

- `leader_lease_expires_and_can_be_disabled`：deadline=1000 时 999 有效、1001 失效，
  `enabled=false` 始终有效；
- 3 节点自动选主 e2e 全部通过（续期正常）；
- workspace：**451 passed / 0 failed**；clippy、docs gate。

## 3. 限制

- 租约仅由本机选举线程续期，未通过网络租约或额外心跳传播；
- 续期周期 300–499ms、租约 1500ms，进程停顿超过租约后按 NOT_LEADER 拒绝写入。
