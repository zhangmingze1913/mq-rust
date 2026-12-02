# R435 · members 改读 openraft，remove 改 SetNodes；4 节点复测受阻

> 日期：2026-12-02  
> 结果：`members` 改为 openraft 真实 voter 集合；`remove_node` 改用 `SetNodes`；复测时 leader 变动导致 add 返回 forward 错误。

---

## 1. 代码变更

- `MessageRaft::members()` 使用 `metrics().borrow_watched()`，返回 `voter_ids()`；
- `remove_node` 改为 `ChangeMembers::SetNodes(peers - node)`；
- 新增 `use openraft::async_runtime::watch::WatchReceiver`。

## 2. 复测

启动 4 号 broker 后：

```text
members = [1,2,3]（3 节点）
POST /raft/add on mq-broker-2 -> {"error":"not leader"}
POST /raft/add on mq-broker-3 -> {"error":"has to forward request to: None, None"}
```

Controller 视图同时出现：

```text
broker-1 view: master=broker-1, leaders={broker-3:true}
broker-3 view: master=broker-3, leaders={broker-3:true}
```

leader 视图不一致，openraft 也无可转发 leader，扩容未完成。

## 3. 判断

- 不是 remove 逻辑本身，而是 4 号未入组期间集群 leader 不稳定；
- view 是 30s 心跳快照，会滞后；
- 需要在 3 节点稳定后再加 4，且从 openraft 实时 leader 发起。

## 4. 后续

- 用 `/raft/state` 增加 `leader`（openraft metrics）而不是依赖 Controller view；
- add/remove 前等待 leader 稳定；
- 再跑 4 节点缩容。

## 5. 质量门禁

```text
workspace: 133 项通过
cargo fmt / clippy: 通过
```
