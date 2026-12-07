# R878 · 容器回归：acceptance docker（333 + 故障切换，第 16 次）

> 日期：2026-12-07
> 计划来源：R877 quick 全绿后的 docker 轮换
> 结果：`acceptance.sh docker`（02:42:45Z–02:48:47Z）全绿；故障切换 new_leader=2。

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

- 容器矩阵全绿（第 16 次），gate 无重试；
- 故障切换连续三轮 `new_leader=2`，选主行为稳定；
- 阈值缓存改动（R876）在容器模式下无影响。

## 3. 下一步

- R879：维护/观察轮次。
