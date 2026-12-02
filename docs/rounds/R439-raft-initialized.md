# R439 · `initialized` 改为按 voter 集合判断

> 日期：2026-12-02  
> 结果：`/raft/state.initialized` 不再只看 Raft 句柄，而是 `members` 非空；被移除的 idle 节点显示 false。

---

## 1. 变更

之前：

```text
initialized = messages.is_some()
```

现在：

```text
initialized = members 非空
```

## 2. 实测预期

- 3 节点：`initialized=true, members=[1,2,3]`；
- 被 remove 的 4 号：`initialized=false, members=[], leader=null`。

## 3. 验证

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仍是诊断字段；
- 未重新构建镜像做 4 节点复测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（133 项）
```
