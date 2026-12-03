# R557 · P4：`/raft/state` 字段语义文档

> 日期：2026-12-04  
> 结果：新增 `docs/31-raft-state-fields.md`，固定 `messages`/`total_messages`/`last_applied`/阶段耗时/RPC/日志保留的语义与边界。

---

## 1. 内容

- 身份与成员：initialized/members/leader/leader_changes；
- 进度：last_applied/last_log_index/messages/total_messages；
- 明确 `messages` 是快照尾部或全量，`total_messages` 是累计；
- 持久化阶段：persist/register/dedup/index/cq；
- CommitWriter 分段；
- RPC connect/exchange；
- 查询计数；
- 日志保留 env 与权衡；
- 边界：诊断字段非业务数据、单次采样不代表稳定性能、崩溃窗口可能滞后一条 entry。

## 2. 验证

```text
workspace: 140 项通过（文档改动）
docs consistency: OK
```

## 3. 后续

- P3 kind 多节点/PVC；
- P1 固定环境再基准；
- P4 1.0 检查清单。
