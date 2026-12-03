# R527 · 600s 稳定性（15s 选举）：无选主，但吞吐塌陷

> 日期：2026-12-03  
> 结果：`election=15s` 下 600s 无 leader 切换（changes=1）、三副本 total 一致 281856；但 `sent=193,792 failed=18,432`、`p99=301s`，长跑吞吐显著退化。

---

## 1. 结果

```text
FULL_LINK_RESULT sent=193792 failed=18432 received=202496
p50=135ms p99=301281ms seconds=600
```

最终状态：

```text
三副本 applied=281856 total=281856 leader=1 leader_changes=1
```

## 2. 解读

- 选举调大后确实没有再选主；
- total 三副本一致，说明计数链路稳定；
- 但 600s 内只成功 193,792 条，平均约 323 条/秒；
- p99 301s，说明大量请求长时间排队；
- 18,432 次失败。

## 3. 判断

- 瓶颈不在选主，而在长跑后的写入/应用/索引路径；
- 可能因素：`writer_recv` 长尾、IndexFile、快照、GC、磁盘竞争；
- 环境为 4CPU WSL + 单节点 Docker，不代表生产；
- 不宣称 5 万 TPS，也不宣称长跑稳定。

## 4. 验证

```text
workspace: 140 项通过（代码未变）
docs consistency: OK
```

## 5. 后续

- 采集 600s 期间 CPU/IO/各阶段耗时曲线；
- 分析 p99 301s 的排队来源；
- 缩短快照/批量索引停顿；
- 对比默认选举配置。
