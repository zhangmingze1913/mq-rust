# R1001 · kind PVC 持久化与杀 broker 追平

> 日期：2026-12-11
> 目标：完成 docs/32 第 2 条中的 PVC 持久化 + 杀 broker 追平。
> 结果：kind 三节点上 **3 个 PVC 全部 Bound（local-path, 2Gi）**；leader 写入 5 条后
> 三节点均 count=5；删除 follower pod 并由 PVC 重启后三节点仍为 **5/5/5**
> → `K8S_PVC_CATCHUP_OK target=5`。

---

## 1. 部署

- 清单：`deploy/k8s/raft3.yaml`（volumeClaimTemplates，默认 StorageClass=standard）；
- 本地补丁：镜像 `mq-rust:kind`；anti-affinity 改为 **required**（与 R1000 一致）；
- 清理 control-plane 污点以提供第三个可调度节点；
- 结果：三个 broker 分别落在 `mqrust-worker` / `mqrust-control-plane` / `mqrust-worker2`。

## 2. PVC

```text
data-mq-rust-broker-0  Bound  2Gi  RWO  standard
data-mq-rust-broker-1  Bound  2Gi  RWO  standard
data-mq-rust-broker-2  Bound  2Gi  RWO  standard
```

## 3. 持久化 + 追平

1. 经 leader 的 remoting 端口发送 5 条（RawSendSmoke）；
2. 等待三节点收敛：`0:5 1:5 2:5`；
3. `kubectl delete pod mq-rust-broker-1`（follower），StatefulSet 用原 PVC 重建；
4. 重新端口转发并等待：三节点 **5/5/5** → `K8S_PVC_CATCHUP_OK target=5`。

说明：重启后的 pod 在 PVC 上恢复 store，并通过 Raft 日志补齐缺失条目；
脚本对 port-forward 与发送均做了重试（重启期间 forward 会静默失效）。

## 4. 1.0 门槛核对（对照 docs/32）

| 条件 | 状态 |
|---|---|
| 固定 CPU 3×600s：failed ≤1%、p99 ≤10s、leader 稳定 | ✅ R999（failed 0%、p99 56.9–181ms、changes 0） |
| 3 节点 kind 成功 | ✅ R1000 |
| anti-affinity 生效 | ✅ R1000/R1001（required，3 节点各 1 副本） |
| PVC 持久化 | ✅ R1001（3×2Gi Bound） |
| 杀 broker 追平 | ✅ R1001（5/5/5） |

**四项门槛均有本环境可复现证据。** 发布前仍需处理/记录的两个运维事项：

1. `/ready` 为 leader-only → follower 在 StatefulSet 中不 Ready，滚动更新会受阻；
   建议 broker readiness 使用 `/health` 或 TCP 10921，`/ready` 保留给 leader 感知场景；
2. 默认持久化模式（interval=0）集群 sync ~70 TPS，性能模式需显式设置
   `MQ_RAFT_FSYNC_INTERVAL_MS=10`；发布说明需明确默认策略与容量预期。

## 5. 验证

```text
本轮 k8s 实机 + 脚本/文档（无 Rust 变更）：
cargo test --workspace → 361 passed（沿用 R1000）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix → 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R1001)
```
