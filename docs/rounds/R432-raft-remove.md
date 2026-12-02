# R432 · `/raft/remove` 动态缩容

> 日期：2026-12-02  
> 结果：新增 `MessageRaft::remove_node` 与 Admin `POST /raft/remove?node=N`，补齐动态扩/缩容 API。

---

## 1. 变更

```text
mq-raft:
  remove_node(node_id):
    change_membership(RemoveNodes{node})
    peers.remove(node)

admin:
  POST /raft/remove?node=4
  非 leader -> 409
  成功     -> {"removed":4}
```

`/raft/add` 已存在（add_learner + change_membership）。

## 2. 测试

`controller_admin` 增加：

```text
POST /raft/remove?node=4（未初始化 Raft）-> 400
```

## 3. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 未做 4 节点真实缩容实测；
- 删除最后一个 voter 会被 openraft 拒绝；
- follower 的 peers 表需各自更新。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```
