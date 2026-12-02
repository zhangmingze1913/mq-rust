# R473 · K8s 3→4 动态扩缩容清单

> 日期：2026-12-02  
> 结果：新增 `deploy/k8s/raft3-dynamic.yaml`（3 副本、peers 已含 4 号）与 `DYNAMIC-SCALE.md`；仍无真实 K8s 实测。

---

## 1. 新增

- `deploy/k8s/raft3-dynamic.yaml`：由 `raft4-multi.yaml` 改为 `replicas: 3`，peers 保持 1–4；
- `deploy/k8s/DYNAMIC-SCALE.md`：3→4→3 步骤与边界。

## 2. 流程

```sh
kubectl apply -f deploy/k8s/raft3-dynamic.yaml
sh deploy/k8s/scale-raft.sh add 4
sh deploy/k8s/scale-raft.sh remove 3
```

- 只有 0 号初始化 Raft；
- 4 号启动后 idle；
- add/remove 由脚本找 leader 后调用。

## 3. 验证

```text
YAML replicas: 3，peers 1–4
scripts/test-k8s-scale.sh mock 通过（R471）
```

## 4. 边界

- 未在真实 K8s 运行；
- 未验证 PVC/namesrv 路由；
- 缩容后需手工清理 PVC。

## 5. 质量门禁

```text
workspace: 136 项通过（清单/文档改动）
```
