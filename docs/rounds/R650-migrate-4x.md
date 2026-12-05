# R650 · 4.9.8 CommitLog 导入工具（migrate-4x）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G2（4.9.8 存储互操作）
> 结果：新增 4.9.x CommitLog 解析器与 `migrate-4x` 导入工具：按 4.9.8 记录布局读取、校验 magic/长度/body CRC，再写入 mq-rust store。测试 240 → 243。

---

## 1. 4.9.8 记录布局

`crates/mq-broker/src/commitlog4x.rs` 按 88 字节定长头解析：

```text
totalSize(4) magic(4) bodyCrc(4) queueId(4) flag(4) queueOffset(8)
physicalOffset(8) sysFlag(4) bornTimestamp(8) bornHost(8)
storeTimestamp(8) storeHost(8) reconsumeTimes(4)
preparedTransactionOffset(8) bodyLength(4) body topicLength(1) topic
propertiesLength(2) properties
```

严格校验：`totalSize` 边界、magic（`0xAABBCCDD`/`0xAABBCCDE`）、body CRC32（4.9.8 用标准 CRC32）、topic/properties 长度；尾部全零区域（预分配空间）视为结束。

## 2. 工具

```text
migrate-4x --commitlog <file> [--store-root <dir>] [--queue-nums N] [--dry-run]
```

- `--dry-run`：只解析并打印记录数、topic 分布；
- 导入：逐条 `BrokerStore::append`，保留 topic/body/properties/timestamps/flags/host；
- **队列 offset 与物理 offset 由 mq-rust 重新分配**（目标 store 使用自己的布局），消费从 0 开始；
- `queueId` 按 `--queue-nums` 取模（4.9.8 队列数可能与目标不同）。

## 3. 测试（+3）

- `commitlog4x::tests::parses_4x_records_in_order`：两条记录字段、body、properties、时间戳；
- `commitlog4x::tests::rejects_corrupted_or_truncated_records`：CRC 损坏、body 损坏、截断文件；
- `migrate_4x::migrate_4x_imports_a_commitlog_into_the_store`：构造 4.9.8 文件 → `--dry-run` 输出 `parsed 2 records` → 导入 → 打开 store 读回 body/properties/时间戳。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 243 passed / 0 failed
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 双向互读 | 只做 4.9.8 → mq-rust 导入；mq-rust → 4.9.8 工具读取（反向转换）未做 |
| offset 保持 | 导入后队列/物理 offset 重排，历史消费位点不迁移 |
| 多文件/目录 | 仅接受单个 CommitLog 文件，未按目录顺序遍历 |
| 真实数据验证 | 测试使用按 4.9.8 布局构造的字节级 fixture，未用真实 4.9.8 broker 数据目录 |

## 5. 下一步

- R651：G16 收尾（317/315）或 G2 反向互读/目录遍历；也可开始 G13（延时消息走 `SCHEDULE_TOPIC_XXXX`）。
