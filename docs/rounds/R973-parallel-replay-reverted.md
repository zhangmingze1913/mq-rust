# R973 · 并行回放的负结果与启动路径回归测试

> 日期：2026-12-10
> 目标：并行化 `append_restored`（21 万条约 250ms）
> 结果：并行回放导致 CQ 一致性异常、启动变慢（868→1,570ms），**已回退**；
> 改为新增覆盖 8 分片 + CQ 尾部修复的回归测试（测试 351 → 352）。

---

## 1. 尝试与负结果

按 `(topic, queue)` 分组、每个队列一个线程并行 `append_restored`（>4096 条时启用）：

| 指标 | HEAD（串行回放） | 并行回放 |
|---|---|---|
| ready | 868 / 880 ms | **1,570 / 1,583 ms** |
| replay 相位 | 525 / 535 ms | 523 / 547 ms（未变快） |
| `cq-repaired` 相位 | 343 / 345 ms | **1,047 / 1,036 ms** |

并行回放后恢复出的队列与 CQ 期望不一致，`repair_cq` 走了全量重写路径，反而更慢。
根因未进一步定位（回放涉及全局索引/去重锁与 CQ 期望顺序），**已回退**并记录。

## 2. 新增回归测试

`large_store_reopens_across_eight_shards_and_repairs_cq_tail`：

- 8 分片、4 队列、5000 条消息；
- 关闭后人为截断 queue 0 的 CQ 尾部 5 条（模拟不干净关闭）；
- 重新打开：走 R971 的**尾部追加修复**与 R970 的并行分片恢复、R972 的启动跳过重写；
- 断言 4 个队列长度与 `queue_offset` 全部精确、`query_by_key` 可查到末条消息。

测试数 351 → **352**。

## 3. 当前启动基线（R970–R972 生效，200k 条 + 10k 预热、8 分片）

```text
ready: 868 / 880 ms
（最初串行恢复 + 全量 CQ 重写 + 全量 index-log 重写：1,695 ms → 约 −49%）
```

宿主状态不同批次差异明显，绝对值以同批对照为准。

## 4. 验证

```text
cargo test --workspace → 352 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=352）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=352, round=R973)
```

## 5. 下一轮（R974）

1. 不改回放并发；改为分析 `append_restored` 的 CPU 占比（索引/去重/队列锁），选择性优化；
2. 宿主稳定时复测写盘 offload 与 64/96 连接、p99；
3. 进入第二步：业务场景全覆盖测试（矩阵扩展、故障/重启/大消息/多消费者场景）与全链路复核。
