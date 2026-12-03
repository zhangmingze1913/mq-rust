# R549 · R120 收束：非硬件规划完成情况

> 日期：2026-12-03  
> 轮次：R120（目标轮次上限）  
> 结论：计划内非硬件项已实现并有测试/实测；剩余为硬件/环境受限的性能与 K8s 多节点验证，不宣称 5 万 TPS 或 1.0。

---

## 1. 目标项完成情况

| 项 | 状态 | 证据 |
|---|---|---|
| 轨迹按时间分页 | 完成 | R381，`/traces?from&to&limit` |
| 动态 K8s 扩节点 / raft add | 完成（kind 单节点+动态） | R496/R500；Docker 3→4→3；peers 修正 |
| Raft RPC 编码/压缩 | 完成 | R430/R431；`MQB1`/`MQB2` LZ4 |
| CommitLog 组提交 | 完成 | R443/R477；合并封顶 R528/R529；Append 32 R545 |
| CQ/dedup 锁拆分 | 完成 | R444/R445 |
| Raft 持久化正确性 | 完成 | bincode R505；total R513–R522；SIGTERM 快照 R534/R535 |
| 重启追平 | Docker 验证 | R520/R522；连续 3 次 total 稳定 |
| 每轮 fmt/clippy/test | 完成 | 最新 140 项 |
| 自动提交 GitHub | 完成 | main + `v0.9.0-rc.1` |

## 2. 本轮新增优化

- CommitWriter 合并按消息数封顶 4096（R528/R529）：600s p99 301s→19s；
- `MQ_COMMIT_COALESCE_MAX` 可配（R530）；
- SIGTERM 优雅关闭落快照（R534/R535）；
- `MQ_SEND_WAIT_APPLIED=0`：600s sent 266,752→615,680（R537）；
- Raft RPC 超时 5s（R539），failed -11%；
- Raft Append 条目默认 32（R545），60s sent +22%；
- `/raft/state` 增加 total/last_applied/last_log_index/rpc_connect_us/rpc_exchange_us。

## 3. 未完成/硬件受限

- 稳定 5 万 TPS：未达成，不宣称；
- 600s 仍有 2–4 万失败、p99 秒级；
- leader_changes 仍有 1–3；
- kind 多节点/PVC、anti-affinity 未复验；
- 安全 purge（日志增长）；
- 1.0 未发布。

## 4. 质量

```text
workspace: 140 项通过
cargo fmt / clippy -D warnings 通过
docs consistency: OK
```

## 5. 结论

非硬件功能规划已完成；性能结论受 4CPU WSL/单节点 Docker 限制，保持 `0.9.0-rc.1` 与诚实边界。
