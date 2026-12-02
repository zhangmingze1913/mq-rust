# R486 · K8s mock 增加 replicas 断言

> 日期：2026-12-03  
> 结果：`test-k8s-scale.sh` 新增 `--replicas=4/3` 断言，覆盖扩容/缩容的 StatefulSet 参数。

---

## 1. 新增断言

```text
add 4:
  kubectl scale statefulset mq-rust-broker --replicas=4
  /raft/add?node=4

remove 3:
  kubectl scale statefulset mq-rust-broker --replicas=3
  /raft/remove?node=4
```

## 2. 结果

```text
scale-raft mock: OK
```

## 3. 意义

- 之前只验证 add/remove URL，未验证 scale 参数；
- 现在副本数与 add/remove 节点号都被断言；
- 仍不覆盖真实 kubectl/PVC/网络。

## 4. 验证

```text
workspace: 137 项通过（脚本改动）
```

## 5. 质量门禁

```text
workspace: 137 项通过
```
