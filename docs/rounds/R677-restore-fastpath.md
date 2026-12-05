# R677 · 启动回放优化：跳过逐条 CQ 写入（G4 中间进展）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（索引化启动的前置优化）
> 结果：恢复路径改用 `append_restored`，跳过每条消息的 ConsumeQueue open+flush（磁盘上 CQ 已存在，`repair_cq` 仅在长度不符时重建）。1M 实测回放 **42.5s → 30.3s（-29%）**，快照启动 51.9s → 42.0s（-19%）。测试保持 266。

---

## 1. 改动

`crates/mq-broker/src/store.rs`：

- 新增 `append_restored(msg)`：`register_message(..., defer_cq=true, record_indexes=true)`；
- 打开 store 的回放循环与快照恢复路径都改用它；
- 原有 `repair_cq()` 仍在回放后执行：CQ 文件长度与内存队列一致时跳过，不一致（旧数据/中断）才重建。

这样恢复 1M 条消息时不再每条都 open CQ 文件 + flush，而是复用磁盘上已有的 CQ。

## 2. 实测（同环境：WSL 6 vCPU/6GB/SSD，1M × 64B）

| 指标 | R675（优化前） | R677（优化后） |
|---|---|---|
| 批量写入 | 19.9s（50k/s） | 18.7s（53.5k/s） |
| 冷启动回放 | 42.5s | **30.3s（-29%）** |
| 写快照 | 3.3s | 3.2s |
| 冷启动快照 | 51.9s | **42.0s（-19%）** |

```text
== append
append messages=1000000 ms=18677 rate=53541/s
== cold open without snapshot (commitlog replay)
open_only ms=30314 snapshot=false messages=1000000 bytes=64000000
== checkpoint
checkpoint ms=3161
== cold open with snapshot
open_only ms=42042 snapshot=true messages=1000000 bytes=64000000
```

## 3. 结论

- 优化有效（回放降 29%），但**仍距 G4 的 <2s 目标一个数量级**；
- 快照启动仍慢于回放（快照是单文件串行解码 + 全量内存载入）；
- 根因未变：启动把**全部消息载入内存**。真正解法仍是"只加载队列索引 + 消息懒加载"（`read_from_cq` 已具备按 CQ 读取 commitlog 的能力，需要让 `min/max_offset`、append 位点、retention 等脱离内存消息 vec）。

## 4. 文档

- [33-计划](../33-对标复评与实施计划.md) G4 追加 R677 数据；
- [35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1 更新为"回放已优化 29%，仍待索引化"；
- README / CHANGELOG 同步，保持"未达 <2s"的如实表述。

## 5. 下一步

- R678：索引化启动原型（lazy message load）——把 `QueueState` 拆成"索引 + 懒加载消息"，先支持 `bench-store --open-only` 与读路径，再补写路径。
