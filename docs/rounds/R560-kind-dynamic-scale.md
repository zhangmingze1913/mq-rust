# R560 · P3：单节点 kind 动态 3→4→3

> 日期：2026-12-04  
> 结果：修复 `scale-raft.sh` 的 leader pod 选择 bug 后，3→4 返回 `{"added":4}`、members `[1,2,3,4]`；4→3 返回 `{"removed":4}`、members `[1,2,3]`，total 保持 192。

---

## 1. 修复

`deploy/k8s/scale-raft.sh` 的 `find_leader` 原来返回“第一个有 leader 的 pod”，而不是 leader 对应的 pod：

```sh
# before
printf '%s %s\n' "$pod" "$leader"
# after
printf '%s %s\n' "$STS-$((leader - 1))" "$leader"
```

不改的话，POST 会打到 follower，返回 `{"error":"not leader"}`。

## 2. 扩容

```text
kubectl scale statefulset mq-rust-broker --replicas=4
/raft/add?node=4&addr=mq-rust-broker-3.mq-rust-broker:19301
{"added":4}
members=[1,2,3,4]
```

## 3. 缩容

```text
scale --replicas=3
/raft/remove?node=4
{"removed":4}
members=[1,2,3]
total_messages=192
```

## 4. 结论

- 单节点 kind 上动态 Raft 扩缩可用；
- 数据在扩缩过程中保留；
- 多节点 kind/anti-affinity 仍受环境阻塞（R558）。

## 5. 验证

```text
workspace: 140 项通过（脚本修复）
docs consistency: OK
```
