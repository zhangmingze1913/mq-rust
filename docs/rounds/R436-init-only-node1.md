# R436 · 只让 1 号初始化 Raft；leader 字段；缩容仍保留 voter

> 日期：2026-12-02  
> 结果：修复每个新 broker 都初始化自己的 Raft 组导致的 term 竞争；`/raft/state` 增加实时 leader；4 节点 add 成功，remove 返回成功但 4 仍是 voter。

---

## 1. 关键修复

之前：

```text
initialize = !marker.exists()
```

每个新 broker（包括第 4 个）都会 `initialize` 自己的 Raft 组，4 号用 1–4 peers 初始化后参与选举，制造 term 竞争。

现在：

```text
initialize = !marker.exists() && raft_id == 1
```

只有 1 号建群，其他节点等待 leader 复制。

## 2. leader 字段

`/raft/state` 新增：

```json
{"leader":1,"members":[1,2,3],"messages":0}
```

数据来自 openraft `metrics().current_leader`，不再依赖 Controller view。

## 3. 4 节点实测

3 节点稳定：

```text
leader=1 members=[1,2,3]
```

启动 4 号后：

```text
POST /raft/add?node=4 -> {"added":4}
members=[1,2,3,4]
```

`POST /raft/remove?node=4`：

```text
{"removed":4}
```

但 5s/15s 后：

```text
members=[1,2,3,4]
```

4 节点 20s 压测仍正常：

```text
sent=78,080 failed=0
```

## 4. 根因

openraft `ChangeMembers::SetNodes` 只“添加/替换”，**不会移除不在 set 里的节点**；要移除 voter 需 `ReplaceAllVoters` 或按官方两步流程。

## 5. 后续

- `remove_node` 改用 `ReplaceAllVoters`；
- 验证 joint config 结束后 members 不含 4；
- 再做 3 节点缩容压测。

## 6. 质量门禁

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```
