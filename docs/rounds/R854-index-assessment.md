# R854 · `index/` 复用评估（结论：暂不实现）

> 日期：2026-12-06
> 计划来源：F2 可选项（`index/` 复用）
> 结果：真实 4.9.8 index 文件可打开、可见 6 条键记录，但按 key 查询命中 0 条；判定槽链语义不兼容，**暂不复用**，代码保持 R852 状态。

---

## 1. 实测

真实样本 `/tmp/rmq4-real/store/index/20261207032726913`（17 位时间戳命名）：

```text
IndexFile::open → capacity=(5,000,000 slots, 20,000,000 entries)，used_slots=6
last_update=(392, 1796585246940)
```

查询（3 条消息 × KEYS+UNIQ_KEY = 6 个条目）：

```text
RealStoreTopic#sdk4-key-0 -> 0 hits
RealStoreTopic#sdk4-key-1 -> 0 hits
RealStoreTopic#sdk4-key-2 -> 0 hits
sdk4-key-0 / sdk4-key-1 / sdk4-key-2 -> 0 hits
```

## 2. 分析

- 头布局一致（40 字节头 + 5M×4 字节槽 + 20M×20 字节目录），`used_slots=6` 说明文件里确有记录；
- mq-store 的 hash 已按 RocketMQ 的 Java `String.hashCode()`（UTF-16 ×31）实现，键格式也与 `topic#key` 一致，但查询仍落空；
- 因此差异在**槽链/条目语义**（slot → 条目索引的编码、time-diff 语义、链遍历方向），不是简单路径问题；
- 直接启用会带来两类风险：把 mq-rust 语义的条目写进 4.9.8 文件（减少互通性），以及 lazy 启动时误建空的 `000…` 文件覆盖真实索引。

## 3. 决策

- **暂不复用 `index/`**，也不在 lazy 模式启用 index 写入；代码回退到 R852 状态（直读 `commitlog/`+`consumequeue/` 已满足数据访问）；
- 记录为 F2 的可选遗留项，需单独的"索引格式对齐"任务（先做槽链字节级对照，再实现读/写）。

## 4. 结论边界

- F2 主目标（4.9.8 存储直读）保持完成（R851，3/3 消费成功）；
- 按 msgId/KEYS 的查询在 4.9.8 直读数据上仍走"扫描 CQ/commitlog"的回退路径（正确但慢），与 R852 相同；
- 测试保持 334（本轮回退实验代码，未改变发布行为）。

## 5. 下一步

- R855：可选做一次 quick 回归确认回退无影响；
- 或整理最终"已知限制清单"并收尾。
