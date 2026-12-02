# R481 · 异步 index_log

> 日期：2026-12-03  
> 结果：新增 `--index-log-async`，index_log 批量写改由后台线程执行，apply 只做 JSON 编码与入队。

---

## 1. 变更

- `BrokerStore` 新增 `index_log_tx`，`index_log` 改为 `Arc<Mutex<CommitLog>>`；
- 构造时若开启异步：创建 channel + 后台线程，循环 `append_batch`；
- 批量 apply：编码 payload 后 `tx.send`，不再等磁盘；
- 单条路径仍同步（诊断用）。

## 2. 开关

```text
--index-log-async
```

默认 false，行为不变。

## 3. 预期

- `index_log_us` 应显著下降（只剩 JSON 编码与入队）；
- 后台线程单独承担磁盘写；
- 崩溃时可能丢失队列中的元数据。

## 4. 验证

```text
workspace: 136 项通过
cargo fmt / clippy: 通过
```

## 5. 边界

- channel 无界，极端情况内存增长；
- `compact_metadata` 与后台线程共用锁；
- 未实测。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（136 项）
```
