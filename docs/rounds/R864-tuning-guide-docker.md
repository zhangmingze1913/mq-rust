# R864 · 调优指引（flush/尾延迟）+ 容器回归（333）

> 日期：2026-12-06
> 计划来源：R863 的 flush 结论落地为可执行指引；随后 docker 轮换回归
> 结果：docs/38 新增第 8 节调优指引；`acceptance.sh docker` 全绿（333 + 故障切换）。

---

## 1. 调优指引（docs/38 §8）

| flush 间隔 | 丢失窗口 | 慢请求（>10ms） | p999 | 相对 TPS |
|---|---|---|---|---|
| 500 ms | ≤0.5 s | 42 / 37 | 48–50 ms | 5.8–5.9k |
| 1000 ms（默认） | ≤1 s | 21 / 26 | 18 ms | 6.5k |
| 2000 ms | ≤2 s | 6 / 5 | 4–5 ms | 6.5–6.8k |

建议：
- 默认 1000ms（通用）；
- 尾延迟敏感、可接受 2s 窗口 → `--flush-interval-ms 2000`；
- 持久性优先 → 500ms 或更小；
- 零丢失 → 同步刷盘（性能另测）。

## 2. 容器回归（23:37:38Z–23:42:12Z）

```text
ACCEPTANCE gate=PASS / sdk4=PASS / sdk5=PASS / sdk_lazy=PASS
ACCEPTANCE admin_smoke=PASS / migrate_100k=PASS / docker_raft=PASS
ACCEPTANCE_OK mode=docker
DOCKER_RAFT_CLUSTER_OK leader=1
DOCKER_RAFT_FAILOVER_OK leader=1 new_leader=3
```

## 3. 结论

- 调优建议有实测依据（R863），并明确写入规划文档；
- 容器门槛第 12 次全绿，测试保持 333。

## 4. 下一步

- R865：维护/轮换（full），或收尾整理发布说明。
