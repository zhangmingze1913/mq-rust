# R453 · apply 分段计时：persist/register/dedup/cq

> 日期：2026-12-02  
> 结果：`append_batch` 增加四段计时，`/raft/state` 暴露累计微秒；用于定位 apply 内部热点。

---

## 1. 变更

`append_batch`：

```text
persist: writer.submit_batch / log.append_batch
register: 逐条 register_message
dedup: 按 shard 批量插入
cq: append_cq_batch
```

`store::apply_phase_stats()` 返回四个累计微秒。

Admin `/raft/state` 新增：

```json
{
  "persist_us": 0,
  "register_us": 0,
  "dedup_us": 0,
  "cq_us": 0
}
```

## 2. 验证

```text
workspace: 134 项通过
cargo fmt / clippy: 通过
```

> 说明：全量测试首次运行 `mq-tc::three_node_persistent_restart` 报
> `has to forward request to: None, None`，单独重跑通过；已知偶发失败，
> 与本轮计时改动无关。

## 3. 用途

- 计算各阶段占 apply 时间比例；
- 结合 R452 的 210–277µs/条判断瓶颈在 commitlog、索引还是 CQ。

## 4. 边界

- 计时只在批量路径；
- 原子累计不重置；
- 环境仍有波动。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（134 项，含 1 次 mq-tc 偶发重跑）
```
