# R433 · 4 节点扩容成功，缩容 API 返回 openraft 错误

> 日期：2026-12-02  
> 结果：3 broker + 第 4 broker，`POST /raft/add?node=4` 成功；4 节点 20s 压测 90,368/0；`/raft/remove?node=4` 返回 `Learner 4 not found`。

---

## 1. 扩容

第 4 broker：

```text
--raft-id 4
--raft-peers 1@...,2@...,3@...,4@...
--store-root /data
```

leader（mq-broker-2）上：

```text
POST /raft/add?node=4&addr=mq-broker-4:19301
-> {"added":4}
```

验证：

```text
mq-broker-4 /raft/state -> {"initialized":true,"messages":0}
4 节点 FullLink 20s -> sent=90,368 failed=0 received=90,368
```

## 2. 缩容失败

```text
POST /raft/remove?node=4
-> {"error":"Learner 4 not found: add it as learner before adding it as a voter"}
```

- 该错误来自 openraft `change_membership(RemoveNodes{4})`；
- 说明 4 在 openraft 视图里不是可移除的 voter/learner；
- 需要暴露 membership 后再判断。

## 3. 环境

- Kiri 镜像列表丢失 `mq-rust-test`，已重新 pull temurin 并重建；
- 本次扩容/缩容基于重建后的 R433 镜像。

## 4. 后续

- `/raft/state` 增加 `members`；
- 根据 membership 修正 remove 使用 SetNodes 或先移除 learner；
- 重新做 4 节点缩容实测。

## 5. 质量门禁

```text
workspace: 133 项通过（代码未变）
```
