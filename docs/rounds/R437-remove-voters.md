# R437 · `/raft/remove` 改用 ReplaceAllVoters，4 节点扩缩容闭环

> 日期：2026-12-02  
> 结果：`remove_node` 改用 `ChangeMembers::ReplaceAllVoters`；4 节点 add 后 remove，members 回到 `[1,2,3]`，20s 压测 113,664/0。

---

## 1. 根因

openraft `ChangeMembers::SetNodes` **只添加/替换**，不会移除不在新集合中的节点；所以 `/raft/remove` 返回成功但 4 仍是 voter。

## 2. 修正

```text
remove_node:
  voters = peers - node
  change_membership(ReplaceAllVoters(voters), false)
  peers.remove(node)
```

## 3. 4 节点闭环

```text
3 节点: leader=1 members=[1,2,3]
POST /raft/add?node=4 -> {"added":4}
members=[1,2,3,4]

POST /raft/remove?node=4 -> {"removed":4}
8s 后: leader=1 members=[1,2,3]

20s FullLink: sent=113,664 failed=0 received=113,664
```

## 4. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- 4 号容器仍在运行，只是不再是 voter；生产需同时停容器；
- 未验证缩容后 4 号重启行为；
- 未做 K8s Pod 级缩容。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```
