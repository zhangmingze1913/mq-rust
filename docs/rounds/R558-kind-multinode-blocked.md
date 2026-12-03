# R558 · P3 多节点 kind 创建失败（环境阻塞）

> 日期：2026-12-04  
> 结果：4 节点与 3 节点 kind 集群均在准备阶段失败，未能验证 anti-affinity/多节点；PVC 与动态扩缩仍可在单节点 kind 验证。

---

## 1. 4 节点（control-plane + 3 worker）

```text
kind create cluster --name mq3 --config deploy/k8s/kind-4node.yaml
Preparing nodes ... ✗
ERROR: failed to create cluster: could not find a log line that matches
"Reached target .*Multi-User System.*|detected cgroup v1"
```

## 2. 3 节点（control-plane + 2 worker）

```text
kind create cluster --name mq3 --config deploy/k8s/kind-3node.yaml
kubeadm ... runtime.main
```

kubeadm 初始化/加入失败（与历史 R49x 的 worker join 问题一致）。

## 3. 判断

- 当前 Kiri WSL + 单 Docker VM 资源不足以稳定起多节点 kind；
- 不是清单问题：单节点 kind 可正常创建（历史 R496/R500）；
- anti-affinity 需要至少 3 个可调度节点，暂时无法复验；
- 多节点/PVC 的 PVC 部分可在单节点 kind 完成。

## 4. 后续

- 单节点 kind 复验：
  - StatefulSet PVC 持久化（删 pod 数据保留）；
  - 动态 3→4→3（peers 1–3 + add/remove）；
  - 杀 broker-0 追平；
- 多节点 kind 记录为环境阻塞，需更多内存/独立节点后复验；
- 不宣称 anti-affinity 已验证。

## 5. 验证

```text
workspace: 140 项通过（文档改动）
docs consistency: OK
```
