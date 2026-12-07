# R866 · 容器回归（去抖后）：acceptance docker（333 + 故障切换）

> 日期：2026-12-07
> 计划来源：R865 的 `slave_role` 去抖后验证容器模式
> 结果：`acceptance.sh docker`（00:08:17Z–00:12:50Z）全绿，第 13 次；故障切换 new_leader=3。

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

- 去抖后的测试套件在容器矩阵下同样一次通过（gate 无重试）；
- 1.0 容器门槛第 13 次全绿；
- full（R865，GATE_RETRY=0）与 docker（R866）交替节奏保持。

## 3. 下一步

- R867：维护性轮次（文档巡检/链接检查）或继续轮换；
- 已知限制、性能、调优、发行说明四条线均已归档并有证据。
