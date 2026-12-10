# R990 · 收口：RocketMQ 对比落地清单与最终性能复核

> 日期：2026-12-11
> 目标：汇总本目标（源码对比/未完成补齐/性能与覆盖）成果并做最终复核。

---

## 1. 源码对比落地（R982–R989）

| 轮次 | 对照源码 | 落地改动 |
|---|---|---|
| R982 | `RequestCode`、`AbstractSendMessageProcessor.msgContentCheck` | topic ≤127B、properties ≤32KiB 校验（单发+批量），354 项 |
| R983 | `PullMessageProcessor`、`DefaultMessageStore.checkMessages` | pull 未建主题 → `TOPIC_NOT_EXIST`；批量体 ≤4MiB，356 项 |
| R984 | `PullMessageProcessor.generateOffsetMovedEvent` | `RMQ_SYS_OFFSET_MOVED_EVENT` 审计消息，357 项 |
| R985 | `MessageExtBrokerInner.tagsString2tagsCode` | CQ `tag_hash` = Java tagsCode，358 项 |
| R986 | `ConsumerManageProcessor` | offset 首启语义、空消费者列表 `SYSTEM_ERROR`，360 项 |
| R987 | `ClientManageProcessor.heartBeat` | 心跳创建 `%RETRY%<group>`，361 项 |
| R988 | 启动路径（RocketMQ Reput 思路对比） | index-log 解码 / 物理映射并行，启动 −3.6% |
| R989 | 消费边界（矩阵） | 限流、消费者退出重平衡场景，矩阵 38/38 |

`docs/57` 维护完整的命令覆盖表、已对齐项与保留差异（负 queueId 确定性、越界错误码、
长轮询上限等）。

## 2. 最终性能复核（干净环境、当前 HEAD）

| 指标 | 结果 |
|---|---|
| 发送 48 连接 × 64 在途（预热 20k） | **121,442 / 120,491 / 116,831 TPS**（中位 120,491） |
| broker CPU / 200k 条 | 6.29–6.48 s |
| 拉取（batch 32，预置 200k） | **558,385 条/秒**、17,457 req/s、~2.6 核 |
| 启动恢复 200k 条（8 分片） | restart **899 / 899 ms**，ready **854 / 852 ms** |
| 恢复 RSS | 加载 447 MB / 恢复后 411 MB |
| 同步发送（4 线程 20k） | p50 286–294µs、p99 1.23–1.33ms、p999 18–27ms |

启动较本目标前的 1,695ms（串行恢复+全量 CQ 重写+全量 index-log 重写）累计 **−47%**。

## 3. 验证

```text
cargo test --workspace → 361 passed
acceptance.sh quick → 全 PASS（TOTAL=361）
java-matrix（4.9.8）→ 38/38
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=361, round=R990)
```

## 4. 结论

- 命令/服务面覆盖、关键校验、offset 审计、CQ tagsCode、consumer 管理、心跳重试主题
  均已对齐 4.9.8；保留差异有明确理由并记录；
- 启动路径连续优化（并行恢复/CQ 尾修复/跳过重写/index 并行解码）累计 −47%；
- 业务矩阵 38 个场景覆盖发送（同步/异步/单向/批量/大消息/事务/延迟）、消费
  （push/pull/有序/批量/广播/限流/重平衡/重投/DLQ）、管理（topic/group/offset/stats）等；
- 测试 361 项、5.x 矩阵 7/7，全部干净环境验证并推送。
