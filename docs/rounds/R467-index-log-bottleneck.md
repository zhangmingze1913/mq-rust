# R467 · index 分段实测：index_log 92.7M，IndexFile 不足 1M

> 日期：2026-12-02  
> 结果：leader 的 `index_log_us=92.7M`，`index_file_us=0.76M`；瓶颈是元数据日志，不是 IndexFile。

---

## 1. 60s

`FULL_LINK_RESULT` 未打印，但 broker 侧 `apply_messages=245,760`（960 批 × 256）。

## 2. 分段

| broker | apply_micros | persist | index_maps | index_log | index_file |
|---|---|---|---|---|---|
| broker-1（leader） | 103.9M | 5.0M | 1.34M | **92.7M** | 0.76M |
| broker-2 | 17.4M | 10.7M | 1.24M | 1.25M | 0.81M |
| broker-3 | 16.6M | 10.3M | 1.18M | 0.67M | 0.67M |

- leader index_log 占绝对大头；
- IndexFile 三段中最小；
- 同一批 245,760 条消息，leader index_log 比 follower 慢约 74 倍；
- 与 R462 的 IndexFile 偏斜类似，leader 的元数据写盘异常慢。

## 3. 判断

- R459–R461 针对 IndexFile 的优化并非主瓶颈；
- `index_log`（每条消息 JSON + append_batch）才是 leader 写放大来源；
- 需要异步 index_log 或批量合并/禁用开关。

## 4. 后续

- 把 index_log 写放到后台线程，apply 不等待；
- 或 `--no-index-log` 关闭（重启后从 commitlog 重建）；
- 复测 leader/follower 差异。

## 5. 质量门禁

```text
workspace: 135 项通过（代码未变）
```
