# R1000 · kind 三节点 anti-affinity 与 leader 切换实机验证

> 日期：2026-12-11
> 目标：补齐 docs/32 的"多节点 kind / anti-affinity"阻塞项。
> 结果：kind 3 节点集群创建成功；broker 以 **required anti-affinity** 调度到
> **3 个不同节点**；Raft 选主、跨节点复制、leader pod 删除后重新选主均通过。

---

## 1. 环境与镜像

- kind v0.20.0 + kubectl v1.29.0，`kindest/node:v1.29.0`，3 节点（1 control-plane + 2 worker）；
- 镜像由当前代码 release 二进制构建：`mq-rust:kind`（ubuntu:24.04 基础镜像，
  因 WSL 24.04 构建的二进制需要 glibc 2.38+，debian bookworm 会报
  `GLIBC_2.38 not found`）；
- 移除 control-plane taint，使 3 副本可以各占一个节点：
  `kubectl taint nodes <cp> node-role.kubernetes.io/control-plane-`。

## 2. 调度（required anti-affinity）

把 `raft3-emptydir.yaml` 的 anti-affinity 从 preferred 改为 **required** 后部署：

```text
mq-rust-broker-0  Running  mqrust-worker
mq-rust-broker-1  Running  mqrust-control-plane
mq-rust-broker-2  Running  mqrust-worker2
```

三个 broker 分布在三个节点，required 规则生效。

## 3. 复制与选主

- `/raft/state`：leader=1，三节点均见过同一 leader；
- 经 leader 的 remoting 端口发送一条消息：`RAW_SEND_SMOKE_OK`；
- 三个 broker 的 `/index/query` 均返回 `count=1`（跨节点复制成功）；
- `kubectl delete pod mq-rust-broker-0` 删除 leader pod：
  pod 在 worker 上重建，**new_leader=2**，`K8S_ANTI_AFFINITY_OK leader_change=1->2`。

## 4. 观察到的部署注意点

1. **readiness = leader-only**：`/ready` 对 follower 返回 503，因此 3 副本中只有 leader
   是 Ready（Service 只路由到 leader 是有意设计）；StatefulSet 的滚动更新会因此受阻，
   生产上建议为 broker 使用健康探针（`/health` 或 TCP 10921），把"是否 leader"交给
   namesrv 路由与 `/ready` 单独使用；
2. **PVC 尚未在本轮验证**：本轮使用 emptyDir 验证调度/复制/选主；带 PVC
   （local-path）与杀 broker 追平计划在 R1001 完成；
3. anti-affinity 需要至少 3 个可调度节点（control-plane 默认带污点）。

## 5. 1.0 状态

docs/32 的 kind/anti-affinity 项已**部分达成**：3 节点调度与 leader 切换通过；
**PVC 持久化 + 杀 broker 追平**仍待验证（R1001），因此版本继续保持 `v0.9.0-rc.1`。

## 6. 验证

```text
本轮仅脚本/文档与 k8s 实机（无 Rust 变更）：
cargo test --workspace → 361 passed（沿用 R999）
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix → 38/38；java-matrix5 → 7/7
docs consistency → OK (tests=361, round=R1000)
```
