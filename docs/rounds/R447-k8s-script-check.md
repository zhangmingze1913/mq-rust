# R447 · K8s 扩容脚本语法检查与可执行位

> 日期：2026-12-02  
> 结果：`scale-raft.sh` 通过 `sh -n`，并设置 git 可执行位；本机仍无 K8s，未做 kubectl 实测。

---

## 1. 检查

```text
sh -n deploy/k8s/scale-raft.sh -> 0
git update-index --chmod=+x deploy/k8s/scale-raft.sh
```

## 2. 参数逻辑复核

- `add 4`：scale 到 4，找 leader，add node 4；
- `remove 3`：scale 到 3，找 leader，remove node 4；
- 新 pod 因 R436 不初始化 Raft，启动后 idle。

## 3. 边界

- 只做语法与脚本逻辑检查；
- 未执行 kubectl；
- 未验证 PVC/namesrv 路由；
- 依赖镜像内 bash `/dev/tcp`。

## 4. 质量门禁

```text
workspace: 134 项通过（脚本改动）
```
