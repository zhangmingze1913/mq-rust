# R747 · CQ/索引二进制迁移结论：不可行，以重建代替

> 日期：2026-12-06
> 计划来源：[R737](../rounds/R737-gap-recheck.md) 剩余差距 G2（CQ/index 文件迁移）
> 结论：**不迁移 4.9.x 的 ConsumeQueue/IndexFile 二进制文件**，由 mq-rust 在导入时重建；原因是迁移重写 commitlog 导致物理偏移不再对应。测试保持 303。

---

## 1. 为什么不能直接拷贝

4.9.x ConsumeQueue 条目是 `(8B commitlog physical offset, 4B size, 8B tag hash)`，IndexFile 条目同样保存 commitlog 物理偏移。迁移链路是：

```text
4.9.x commitlog ──解析──▶ StoredMessage ──append──▶ 新 commitlog（新 physical offset）
                                                        │
                                              CQ/索引按新偏移重建
```

`migrate-4x` 通过 `store.append` 重新编码并分配**新的 physical offset**（R743 实测同一份 3 条数据导入后物理偏移为 0/193/386，取决于 mq-rust 的编码布局）。若把 4.9.x 的 CQ 文件原样拷入，条目会指向不存在的旧偏移，读取即错乱。

## 2. 若要做二进制级迁移需要什么

1. 保留原始 commitlog 字节（不重新编码），即"raw copy + 复用原 CQ/index"；
2. mq-rust 的读取路径需完全兼容 4.9.x 的 commitlog 编码（当前 `commitlog4x` 解析器只用于导入，未作为运行时格式）；
3. 索引文件版本、段大小、CQ 文件名规则需逐项对齐。

这是一条独立的"格式直读"路线，工作量与风险都高于重建，且与 1.0 目标无关。

## 3. 当前替代方案（已实现）

| 能力 | 状态 |
|---|---|
| 消息迁移（commitlog） | ✅ R650–R667 |
| 原始 queueId 保留（队列数足够时） | ✅ R740 |
| 消费者位点导入（`--consumer-offset-json`） | ✅ R741 |
| 位点校验（`--print-consumer-offsets`） | ✅ R743 |
| 真实 4.9.8 store 闭环 | ✅ `IMPORT_CLOSED_LOOP_OK` + `MIGRATE_OFFSETS_OK` |
| CQ/索引文件 | ❌ 重建（非拷贝），位点从导入数据重新累计 |

## 4. 影响评估

- 迁移后首轮消费需要按 CQ 重建结果顺序读取，消费者位点若未导入会从 0 开始；
- 索引（按 key/时间）在非 lazy 模式下由导入时重建，lazy 模式下按需扫描（R738）；
- 对账口径：以"消息条数 + 位点"为准，不承诺 CQ/index 文件字节一致。

## 5. 结论

**G2 的 CQ/index 二进制迁移项归档为"不实现（明确理由）"**，docs/35 的 G2 说明与 docs/36 的迁移范围同步更新。若未来需要格式直读，另立设计（raw commitlog 运行时格式）。

## 6. 下一步

- R748：终审归档到 303 项并核对全部文档与远端状态。
