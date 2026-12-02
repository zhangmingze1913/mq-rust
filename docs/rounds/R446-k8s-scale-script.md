# R446 · K8s 动态扩缩容脚本（未在本机 K8s 实测）

> 日期：2026-12-02  
> 结果：新增 `deploy/k8s/scale-raft.sh`，把 StatefulSet 副本数与 `/raft/add`、`/raft/remove` 串起来；本机无 K8s，未实测。

---

## 1. 脚本

```sh
sh deploy/k8s/scale-raft.sh add 4       # 3 -> 4
sh deploy/k8s/scale-raft.sh remove 3    # 4 -> 3
```

流程：

1. `kubectl scale statefulset mq-rust-broker --replicas=N`；
2. `rollout status` 等待；
3. 逐个 pod 请求 `/raft/state` 找 openraft leader；
4. leader 上 `POST /raft/add?node=N&addr=...` 或 `/raft/remove?node=N`；
5. 输出最终 `/raft/state`。

## 2. 前置

- 已应用 `raft4-multi.yaml`，peers 含 1–4；
- 镜像内 bash 支持 `/dev/tcp`；
- 只有 1 号节点初始化 Raft（R436），新 pod 启动后保持 idle。

## 3. 边界

- 本机没有 K8s，脚本未执行；
- 依赖 `kubectl exec` 和 bash /dev/tcp；
- 缩容后 StatefulSet 删除 pod，但脚本不清理 PVC；
- 未验证 namesrv 路由更新。

## 4. 质量门禁

```text
workspace: 134 项通过（脚本改动）
```
