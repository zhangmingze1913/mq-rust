# R925 · quick 回归（341 项）+ 目标收尾总结

> 日期：2026-12-08
> 本目标（第 2 个长期目标：优化/对标/集成测试/指标/文档/结构）第 24 轮收尾。
> 结果：`acceptance.sh quick` 全绿（341 项）；六项子目标全部有可验证证据。

---

## 1. quick 回归

```text
scripts/acceptance.sh quick:
  gate=PASS  sdk4=PASS  sdk5=PASS  sdk_lazy=PASS  admin_smoke=PASS
  QUICK_EXIT=0 / RETRY_COUNT=0 / TOTAL=341
```

代码：R924 提交（`b4db86f`）。

## 2. 六项子目标与证据

| # | 子目标 | 证据 |
|---|---|---|
| 1 | 继续执行建议 | R894 CQ 移出队列锁（release +3.6%）；docs/44 连接级批量：R920 解析复用、R921 流水线度 6.7 帧/读、R922 后处理复用、R923 实测 -7.4% 后回退并标记不再尝试 |
| 2 | 再次对标 RocketMQ | R902（debug 口径）、R907（release：异步 +42.4%、同步 +59.5%、p99 约 1/3、p999 持平）、R912（消费 984 vs 975 持平） |
| 3 | 集成测试与性能分析 | 测试 333→341（8 个集成测试：read/lazy/delay/half/subscriptions/recovery/offsets/admin）；R911 full 验收全绿；R917/R918 p999/刷盘归因 |
| 4 | 整体 mq-rust 指标 | docs/42：release 异步 18,622 / 同步 9,268 / 消费 983 TPS；50k 启动 238ms、lazy 7ms；RSS 74.6→138.8MB；R912 重复测量 |
| 5 | 文档完善 | docs/38 调优、docs/39 §44–§50、docs/42 §8–§12、docs/43 结论表、docs/44 批量评估、README/CHANGELOG/索引同步 |
| 6 | 代码结构重组 | `store/` 拆为 mod/append/read/offsets/admin/half/replica/subscriptions/index_keys + 测试模块；`server.rs` 提取 `parse_send_message`/`finish_send`；每步 339–341 项回归 |

## 3. 已知边界

- 性能结论以 release 为准；debug 数字仅作趋势（docs/43 §4）；
- 连接级合并方向已验证无收益，不再尝试；
- Rust 侧无真实 RocketMQ 集群对比，RocketMQ 数据来自本机 4.9.8（`tools/rmq4-broker`）；
- 消费指标受客户端 20s/batch 100 限制。

## 4. 交付物

- 代码：`crates/mq-broker/src/store/` 模块树、`server.rs` 重构、`tests/` 10 个集成测试文件（含早期 2 个）；
- 文档：docs/36、38、39、42、43、44 与 `docs/rounds/R902–R925`；
- 提交：R902–R925 共 24 个提交，全部推送到 `zhangmingze1913/mq-rust`。
