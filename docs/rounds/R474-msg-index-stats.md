# R474 · msg_index 查询统计；K8s 清单解析校验

> 日期：2026-12-02  
> 结果：新增 `msg_index_queries/msg_index_query_us`，用于验证 leader maps 偏斜是否由 message_by_id 读锁造成；`raft3-dynamic.yaml` 解析通过。

---

## 1. msg_index 统计

`message_by_id`：

```text
msg_index.read().get(msg_id) 前后计时
```

`/raft/state` 新增：

```json
{"msg_index_queries":0,"msg_index_query_us":0}
```

用途：R462/R469 中 leader `index_maps` 明显高于 follower，怀疑 `msg_index.write` 与查询读锁竞争。

## 2. K8s 清单解析

```text
raft3-dynamic.yaml -> 5 docs
kinds: Namespace, Service, Deployment, Service, StatefulSet
StatefulSet replicas = 3
```

## 3. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 查询计时包含等锁；
- 只统计 message_by_id；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```
