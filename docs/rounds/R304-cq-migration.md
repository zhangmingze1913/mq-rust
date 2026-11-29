# R304 · 旧 ConsumeQueue 布局自动迁移

> 日期：2026-11-30  
> 结果：打开现代 CQ 路径时，若发现旧 `<topic>/<queueId>.cq`，自动迁移到 `<topic>/<queueId>/000...`，并按累计条数重命名 `.1/.2`。

---

## 1. 迁移

`ConsumeQueue::open_with_segment` 在创建目录前调用 `migrate_legacy_cq`：

```text
<topic>/<queueId>.cq    -> <topic>/<queueId>/00000000000000000000
<topic>/<queueId>.cq.1  -> <topic>/<queueId>/{:020 entries}
```

- 目标 20 位值是该轮转段的起始 **entry 偏移**（index * segment_entries 语义）；
- 现代首段已存在时不迁移；
- 旧基础路径被直接打开时仍按旧布局读取。

## 2. 测试

`consumequeue_migrates_legacy_layout`：

```text
旧 0.cq / .1 / .2（4+4+2 条）
-> 打开 topic/0/000...
-> len=10，read(8,2) 正确
-> 旧文件消失，新文件存在
```

```text
workspace: 106 项通过
cargo fmt / clippy: 通过
```

## 3. 边界

- 迁移不是崩溃安全的多步 rename；
- 只处理 `.cq` 系列；
- 旧 `.cq` 与新目录同时存在时以新目录为准。

## 4. 质量门禁

```text
cargo fmt / clippy / test  通过（106 项）
```
