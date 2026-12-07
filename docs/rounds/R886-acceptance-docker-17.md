# R886 · 容器回归：acceptance docker（333 + 故障切换，第 18 次）

> 日期：2026-12-07
> 计划来源：R885 后的 docker 轮换
> 结果：`acceptance.sh docker`（04:10:23Z–04:17:26Z）全绿；故障切换 new_leader=3。

---

## 1. 结果（退出码 0）

```text
ACCEPTANCE gate=PASS / gate_docs=SKIP
ACCEPTANCE sdk4=PASS / sdk5=PASS / sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS / migrate_100k=PASS / docker_raft=PASS
ACCEPTANCE_OK mode=docker
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 2. 结论

- 容器矩阵全绿（第 18 次），gate 无重试；
- 故障切换 `new_leader=3`（连续两次）；
- full/docker 交替节奏保持。

## 3. 下一步

- R887：维护观察或继续轮换。
