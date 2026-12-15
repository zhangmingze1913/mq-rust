# DLedger Follower 自动补追（2.8.0-dev）

> 日期：2026-12-15；前置：2.7.0（docs/92）的 DLedger 自动选主与 PUSH。

## 1. 背景

自动选主模式（`--dledger-auto-leader`）下，follower 之前只在收到 leader PUSH 时
应用 entry；若 follower 启动较晚或错过 PUSH，它会落后于 leader 日志。

## 2. 新增

- broker 在主循环中为自动选主模式启动补追线程：
  - 每 300ms 读取共享 `auto_leader`（leader id + 地址）；
  - 以本地 Raft 日志 `last_index + 1` 作为补追游标（随日志持久化）；
  - 向 leader endpoint 发 DLedger GET（beginIndex=next，maxSize=32）；
  - entry body base64 解码为 StoredMessage，写入本地 store；
  - 游标推进到 index+1；
- 与 leader PUSH 并存；store 对相同 msgId 幂等，重复应用不会产生重复消息；
- 补追 entry 通过本地 ControllerService 的 `append_entries` 写入本地 Raft 日志
  并持久化，使 follower 的 GET 与 VOTE lastIndex/lastTerm 同步前进。

## 3. 测试

`dledger_auto_leader` 新增 `late_auto_follower_catches_up_from_leader`：
1. a、b 启动（auto，peers 含 a/b/c），通过 b 发送 `catchup-topic`；
2. 之后才启动 c；
3. 轮询 c 的 `/stats`，断言 `catchup-topic` 出现；
4. 向 c 的 DLedger 端点 GET，断言 entries ≥ 1（本地 Raft 日志也已补追）；
5. 重启 c，断言 entry 数量保持不变（游标来自持久化日志，不重复、不丢失）。

`dledger_auto_leader` 3 个测试全部通过；workspace：**450 passed / 0 failed**；
clippy、docs gate。

## 4. 限制

- 本地 Raft 日志作为补追游标，重启后从 `last_index + 1` 继续；
- 候选选择仍为最小存活 id。
