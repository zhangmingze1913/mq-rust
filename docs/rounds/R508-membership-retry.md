# R508 · membership 变更重试；/raft/state 增加 last_applied/last_log_index

> 日期：2026-12-03  
> 结果：`add_node`/`remove_node` 对 “membership change is blocked” 重试最多 10s；`/raft/state` 暴露 `last_applied`、`last_log_index`。

---

## 1. 背景

R508 全量测试中 `fourth_node_is_added_and_removed` 偶发失败：

```text
membership change is blocked: the leader must first commit a new log of its current term
```

leader 刚选出时 `add_node` 过早调用。真实 API 也有此窗口。

## 2. 变更

- `add_node` / `remove_node` 捕获该错误后 100ms 重试，最多 100 次（10s）；
- 其它错误立即返回；
- `/raft/state` 新增：

```json
{"last_applied":123,"last_log_index":125}
```

用于区分“快照尾部计数”和真实 Raft 进度。

## 3. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 只重试特定错误字符串；
- 10s 后返回最后一次错误；
- 未实测长窗口选主。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
