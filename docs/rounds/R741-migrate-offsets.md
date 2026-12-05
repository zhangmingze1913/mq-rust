# R741 · migrate-4x 导入消费者位点

> 日期：2026-12-06
> 计划来源：[R737](../rounds/R737-gap-recheck.md) 剩余差距 G2（消费者位点从 0 开始）
> 结果：`migrate-4x` 新增 `--consumer-offset-json`，读取 4.9.x `config/consumerOffset.json` 的 `offsetTable` 并写入位点。测试 301 → 302。

---

## 1. 实现

- 新参数 `--consumer-offset-json <file>`；
- 解析 `{"offsetTable": {"group@topic@queueId": offset}}`（也接受裸 map）；
- key 从右按 `@` 拆分（topic 可含 `@`；最后两段为 queueId/topic）；
- queueId 越界或负数跳过；
- 逐条 `store.update_offset(...)`，输出 `imported N consumer offsets from <path>`。

## 2. 测试（+1）

`migrate_4x_imports_consumer_offsets`：
1. 构造 1 条 commitlog + `consumerOffset.json`（`offset-group@offset-topic@0 = 1`）；
2. `--queue-nums 1 --consumer-offset-json ...` 导入；
3. 输出含 `imported 1 consumer offsets`；
4. `store.query_offset("offset-group","offset-topic",0) == 1`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 302 passed / 0 failed
```

## 3. 边界

| 项 | 说明 |
|---|---|
| 格式 | 4.9.x `offsetTable` 或裸 map |
| 越界 | queueId ≥ queue_nums 跳过 |
| 不含 | 消费进度（只导入位点，不迁移重试队列内容） |

## 4. 下一步

- R742：终审归档到 302 项；或把 `--consumer-offset-json` 接入 `validate-4x-store` 闭环脚本。
