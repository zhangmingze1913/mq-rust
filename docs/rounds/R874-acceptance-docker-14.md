# R874 · 容器回归：acceptance docker（333 + 故障切换，第 15 次）

> 日期：2026-12-07
> 计划来源：R873 full 全绿后的 docker 轮换
> 结果：`acceptance.sh docker`（01:50:36Z–01:56:17Z）全绿；故障切换 new_leader=2。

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

- 去抖后 gate 无重试，容器矩阵全绿（第 15 次）；
- 故障切换再次落在 new_leader=2，说明 follower 选主稳定且可复现；
- full（R873）/docker（R874）交替节奏保持。

## 3. 下一步

- R875：观察/维护轮次（文档巡检），或继续轮换。
