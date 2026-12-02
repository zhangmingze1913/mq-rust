# R434 · `/raft/state` 暴露 members

> 日期：2026-12-02  
> 结果：`MessageRaft::members()` 返回 peers 表中的节点 ID，Admin `/raft/state` 新增 `members` 字段。

---

## 1. 变更

```json
{
  "initialized": true,
  "messages": 0,
  "members": [1, 2, 3, 4]
}
```

- 数据源为 `self.peers`（add_node 插入、remove_node 删除）；
- 排序后返回；
- 用于排查 R433 的 `Learner 4 not found`。

## 2. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- peers 是网络地址表，不等于 openraft 的 voter 集合；
- 只是诊断字段，不驱动成员变更；
- 未重新跑 4 节点缩容。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```
