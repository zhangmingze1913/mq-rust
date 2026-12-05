# R675 · 百万级写入/启动基准（快照快速启动的负面结论）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（百万级迁移与启动基准）
> 结果：新增 `bench-store` 与 `scripts/bench-store.sh`；1,000,000 条（64B body）实测：批量写入 ~50k/s，**冷启动回放 42.5s，快照启动 51.9s**——当前快照方案并未带来启动收益，需按数据结论修正 G4 表述与后续设计。测试保持 265。

---

## 1. 工具

- `crates/mq-broker/src/bin/bench-store.rs`：
  - `--messages N --batch B --topic T --body-len L`：批量 append 并计时；
  - `--checkpoint`：写快照 + checkpoint；
  - `--open-only`：冷启动计时，输出 `snapshot=true/false`、消息数、字节数。
- `scripts/bench-store.sh [N]`：append → 无快照冷启动 → checkpoint → 快照冷启动 → 存储体积。

## 2. 实测（WSL Ubuntu 24.04，6 vCPU/6GB，SSD）

```text
== append
append messages=1000000 ms=19901 rate=50247/s
== cold open without snapshot (commitlog replay)
open_only ms=42481 snapshot=false messages=1000000 bytes=64000000
== checkpoint (writes snapshot.bin)
checkpoint ms=3333
== cold open with snapshot
open_only ms=51942 snapshot=true messages=1000000 bytes=64000000
== store size
580M
```

| 指标 | 数值 |
|---|---|
| 批量写入（batch=1000） | 19.9s，约 **50k msg/s** |
| 冷启动（回放） | **42.5s** |
| 写快照 | 3.3s |
| 冷启动（快照） | **51.9s**（比回放慢 22%） |

## 3. 结论（重要）

- R668 的"快照快速启动"在功能上正确（`snapshot=true`），但**不是性能优化**：快照是全部消息的串行编码，加载时要逐条 `append_internal` 并解码，成本不低于回放；而回放可并行扫描分片。
- 百万级启动距 G4 的 "<2s" 目标仍差一个数量级；根因是**启动时把全部消息载入内存**（`Vec<StoredMessage>`），而不是索引结构。
- 正确方向：持久化**队列索引**（queue → physical offset），启动只加载索引，消息按需从 commitlog 读取（4.9.8 的 ConsumeQueue 语义），内存与启动成本随队列长度而非全量消息。
- 因此本轮把 G4 表述从"🟢 快速启动"修正为"🟡 快照可用但无性能收益，待索引化启动"。

## 4. 文档修正

- [35-阶段复核](../35-阶段复核-G清单与1.0路线.md)：G4 行与 P1 表更新为"快照未带来收益，需索引化"；
- [33-计划](../33-对标复评与实施计划.md)：G4 追加基准结论；
- README / CHANGELOG 记录负面结论，不做过度承诺。

## 5. 下一步

- R676：设计并实现"索引化启动"原型（只加载 CQ/队列索引，消息懒加载），用同一 bench 复测；或先做 G14 trace topic 接收等独立项。
