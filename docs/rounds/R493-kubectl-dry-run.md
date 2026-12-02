# R493 · kubectl 客户端 dry-run 受限于无集群

> 日期：2026-12-03  
> 结果：下载 kubectl v1.30.0 成功，但 `apply/create --dry-run=client` 仍需 API discovery，本机无集群，无法离线校验清单。

---

## 1. 尝试

```text
kubectl v1.30.0 下载成功
kubectl apply --dry-run=client --validate=false -f raft3-dynamic.yaml
kubectl create --dry-run=client --validate=false -f raft3-dynamic.yaml
```

两者均报：

```text
unable to recognize ...: Get "http://localhost:8080/api?timeout=32s": connection refused
```

## 2. 结论

- kubectl 即使 client dry-run 也依赖 API discovery；
- 没有 kind/k3s 时无法做 kubectl 级校验；
- 目前可用校验仍是：
  - Python YAML 解析（R473/R474）；
  - mock kubectl 脚本测试（R471/R486）；
  - `sh -n`（R447）。

## 3. 后续

- 在可用 kind/k3s 上跑 `kubectl apply --dry-run=server`；
- 或引入 kubeconform + 本地 schema。

## 4. 质量门禁

```text
workspace: 138 项通过（环境操作，无代码改动）
```
