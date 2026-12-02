# R479 · leader 切换与 apply 停顿计数

> 日期：2026-12-02  
> 结果：`/raft/state` 新增 `apply_max_us`、`apply_slow`、`leader_changes`，用于定位长跑 p99 与选主。

---

## 1. 变更

- `record_raft_apply` 维护最大 apply 耗时与 ≥1s 的慢批次数；
- 200ms 巡检线程调用 `record_raft_leader(raft.leader())`，leader 变化计数；
- Admin 新增：

```json
{"apply_max_us":0,"apply_slow":0,"leader_changes":0}
```

## 2. 用途

- R478 的 600s p99 322s 是否与 leader 切换/慢批对应；
- 对比不同配置的 `apply_max_us`。

## 3. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- leader 计数 200ms 采样，可能漏掉极短切换；
- 慢批次阈值固定 1s；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```
