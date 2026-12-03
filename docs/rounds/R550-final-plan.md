# R550 · 收尾规划（排除 5 万 TPS）

> 日期：2026-12-03  
> 结果：新增 `docs/30-收尾规划.md`，定义 P0 基准、P1 长尾/选主、P2 安全 purge、P3 kind 多节点/PVC、P4 语义与发布，以及停止条件。

---

## 1. 规划要点

- P0：`scripts/bench-600.sh` 可复现基准，记录 JSON/摘要；
- P1：固定环境 600s `failed ≤ 1%`、`p99 ≤ 10s`、`leader_changes ≤ 1`，否则给出硬件证据；
- P2：`MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP` 可配；30 万条后 purge+重启 total 一致；
- P3：3 节点 kind、anti-affinity、PVC、动态 3→4→3、杀 broker 追平；
- P4：字段语义文档 + 1.0 检查清单；未达标保留 rc。

## 2. 不做

- 不宣称 5 万 TPS；
- 不把单次样本当稳定结论；
- 未复验不发布 1.0。

## 3. 验证

```text
workspace: 140 项通过（文档改动）
docs consistency: OK
```
