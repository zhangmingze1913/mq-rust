# R870 · 容器回归：acceptance docker（333 + 故障切换）

> 日期：2026-12-07
> 计划来源：R869 full 全绿后的 docker 轮换
> 结果：`acceptance.sh docker`（01:01:07Z–01:05:36Z）全绿，第 14 次；故障切换 new_leader=2。

---

## 1. 结果（退出码 0）

```text
ACCEPTANCE gate=PASS / gate_docs=SKIP
ACCEPTANCE sdk4=PASS / sdk5=PASS / sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS / migrate_100k=PASS / docker_raft=PASS
ACCEPTANCE_OK mode=docker
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=2
```

## 2. 结论

- 去抖后 gate 无重试，容器矩阵全绿（第 14 次）；
- 故障切换的 new_leader 在本轮为 2（此前多为 3），说明选主落在不同 follower 上，行为正常；
- full（R869）/docker（R870）交替节奏保持。

## 3. 下一步

- R871：观察/维护轮次，或继续轮换；
- 功能、性能、限制、调优、发行说明各线均已归档。
