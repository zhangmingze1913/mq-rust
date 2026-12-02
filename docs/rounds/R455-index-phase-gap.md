# R455 · 补 index_us/phase_batches，核对 apply 时间缺口

> 日期：2026-12-02  
> 结果：新增索引批量段计时与 phase 批次计数；`/raft/state` 可对照 `apply_batches` 与 `phase_batches`。

---

## 1. 变更

```text
apply_phase_stats -> (persist, register, dedup, index, cq, phase_batches)
record_apply_phases 增加 index_us 与批次计数
```

Admin 新增：

```json
{
  "index_us": 0,
  "phase_batches": 0
}
```

## 2. 目的

R454 中 `apply_micros` 49.9M，而四段之和仅 12.2M；新增：

- `index_us`：R454 批量索引段的耗时；
- `phase_batches`：与 `apply_batches` 对比，判断是否有批次未走进度统计。

## 3. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- 仍未计 `stored_from_command` 与 writer 队列外等待；
- 统计口径需要下一次 60s 实测确认。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项）
```
