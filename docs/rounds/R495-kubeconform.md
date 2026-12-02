# R495 · kubeconform 校验 K8s 清单

> 日期：2026-12-03  
> 结果：用 kubeconform v0.6.7 校验 6 个 manifest，33 个资源全部合法；新增校验脚本。

---

## 1. 结果

```text
Summary: 33 resources found in 6 files
Valid: 33, Invalid: 0, Errors: 0, Skipped: 0
```

文件：

```text
mq-rust.yaml
raft3.yaml
raft4.yaml
raft4-multi.yaml
raft3-dynamic.yaml
full-link-k3s.yaml
```

## 2. 新增脚本

- `scripts/check-k8s-manifests.sh`（Linux/WSL，`KUBECONFORM=` 指定工具）；
- `scripts/check-k8s-manifests.ps1`（Windows）。

## 3. 意义

- 比 YAML 解析更强：按 K8s OpenAPI schema 校验字段与类型；
- 仍不是集群级 dry-run，不验证 pod 调度/PVC/网络；
- K8s README 已补充该验证方式。

## 4. 验证

```text
workspace: 138 项通过（脚本/文档）
```

## 5. 边界

- 依赖 kubeconform 与网络 schema；
- 不覆盖 kind-* 集群定义/CRD；
- 未在真实 K8s 运行。
