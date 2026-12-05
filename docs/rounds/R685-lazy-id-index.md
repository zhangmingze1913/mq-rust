# R685 · lazy 模式按需构建 id 索引

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P2（lazy id 索引）
> 结果：lazy 下 `message_by_id` 在首次查询时按需构建 id→(topic,queue,offset) 映射：解码 commitlog 得到 physical→msgId，再用 CQ 条目把 physical 映射为队列位点（retention 后仍正确）。测试 272 → 273。

---

## 1. 实现

`ensure_lazy_id_index()`（仅 lazy 且 `msg_index` 为空时执行一次）：

1. 逐个分片 `CommitLog::open_dir` + `scan`，`StoredMessage::decode` 得到 `physical_offset → msg_id`；
2. 遍历 topic/queue，按需打开 CQ，分块 `read` 条目；
3. 对第 `i` 条 CQ 条目，用其 `commitlog_offset` 查 `physical → msg_id`，写入 `msg_index[msg_id] = (topic, queue, base_offset + i)`。

要点：**不能用解码出的 queue_offset**（commitlog 记录不保存队列位点，解码恒为 0），必须用 CQ 顺序 + `base_offset` 还原；retention 裁剪后 CQ 首条即 base，因此映射依然正确。

`message_by_id` 在 lazy 下命中索引后通过 `read(...)`（CQ → commitlog 按需读）取出消息体。

## 2. 测试（+1）

`store_lazy.rs::lazy_message_by_id_builds_the_map_on_demand`：写入 3 条（msgId `lazy-0..2`）→ lazy 打开 → `message_by_id("lazy-2")` 返回 body `lazy-body-2`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 273 passed / 0 failed
```

（`mq-raft` 的 `fourth_node_is_added_and_removed` 出现一次已知偶发失败，单独重跑通过、随后全量通过。）

## 3. 边界

| 项 | 状态 |
|---|---|
| `message_by_id`（内部 API） | ✅ 首次查询构建索引（约等于一次回放解码） |
| `VIEW_MESSAGE_BY_ID`（Remoting） | 仍被保护：该命令按 **physical offset** 查询，需 physical_index，lazy 未加载 |
| 索引内存 | 构建后驻留 `msg_index`，1M 消息约数十 MB |
| 启动耗时 | 不受影响（仅首次查询付费） |

## 4. 下一步

- R686：lazy 下 `find_by_physical` 按需读取（让 `VIEW_MESSAGE_BY_ID` 真正可用）；或转 P2（netns 分区 / 管理命令 admin 全覆盖 / 307 真代理）。
