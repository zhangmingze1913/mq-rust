# R526 · 15s 选举超时复测：leader_changes 降为 1

> 日期：2026-12-03  
> 结果：`MQ_RAFT_ELECTION_MIN_MS=15000`、`MAX=30000` 下跑 3×20s，三副本 `leader_changes=1`、total 一致 66304，未再出现写入期选主。

---

## 1. 环境

```text
start-election.sh:
  MQ_RAFT_ELECTION_MIN_MS=15000
  MQ_RAFT_ELECTION_MAX_MS=30000
全新卷，预热 60s
```

## 2. 结果

| 轮次 | sent | failed | p50 | p99 |
|---|---|---|---|---|
| 1（冷） | 1,024 | 512 | — | — |
| 2 | 18,432 | 0 | 825ms | 13.7s |
| 3 | 46,848 | 0 | 178ms | 1.0s |

状态：

```text
leader=1 leader_changes=1（三副本）
total_messages=66304（三副本一致）
```

## 3. 判断

- 默认 5s 选举下限在长 I/O 停顿时触发选主；
- 15s 下限下，本次未出现 leader 切换；
- 冷启动仍慢（首轮 1k），随后恢复；
- 吞吐仍受 writer_recv/persist 限制，不是选举单一因素。

## 4. 代价

- 真故障切换最长等待 15–30s；
- 只适合慢盘/批处理场景，需按部署配置。

## 5. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 6. 后续

- 用 15s 配置做 600s 稳定性测试；
- 观测 leader_changes 与 p99；
- 对比默认配置同环境；
- 不据此宣称 5 万 TPS。
