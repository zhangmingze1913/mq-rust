# R858 · 容器回归：acceptance docker（333 项 + 故障切换）

> 日期：2026-12-06
> 计划来源：R857 性能复测后的容器门槛轮换
> 结果：`acceptance.sh docker`（22:36:13Z–22:40:53Z）全绿，3 节点选主 + leader 故障切换（new_leader=3）。

---

## 1. 本轮结果（退出码 0）

```text
ACCEPTANCE gate=PASS
ACCEPTANCE gate_docs=SKIP
ACCEPTANCE sdk4=PASS
ACCEPTANCE sdk5=PASS
ACCEPTANCE sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS
ACCEPTANCE migrate_100k=PASS
ACCEPTANCE docker_raft=PASS
ACCEPTANCE_OK mode=docker

DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 2. 结论

- 测试计数已按 R855 校正为 333，gate 通过；
- 迁移基准、SDK 4.x/5.x、lazy 索引、admin 冒烟、3 节点 Raft 与故障切换全部通过；
- 容器门槛状态：**R858 持续通过**（第 11 次 docker 全绿）。

## 3. 下一步

- R859：可选的维护/观察轮次（文档巡检、链接检查），或再跑一次 full 轮换；
- 已知限制与性能结论均已稳定归档。
