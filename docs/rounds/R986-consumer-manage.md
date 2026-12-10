# R986 · 对齐 ConsumerManageProcessor（360 项）

> 日期：2026-12-11
> 目标：对照 4.9.8 `ConsumerManageProcessor` 补齐 offset/消费者列表行为。
> 结果：`QUERY_CONSUMER_OFFSET` 首启语义与 `GET_CONSUMER_LIST_BY_GROUP` 空列表行为对齐；
> 测试 358 → **360**。

---

## 1. 上游行为

`ConsumerManageProcessor`：

- **QUERY_CONSUMER_OFFSET**：有已提交 offset → `SUCCESS`+offset；否则仅当
  `minOffset <= 0 && !checkInDiskByConsumeOffset(topic, queue, 0)`（队列从 0 起无数据可读）
  时 `SUCCESS`+0，其余 `QUERY_NOT_FOUND`，由客户端套用 LAST/FIRST 策略；
- **GET_CONSUMER_LIST_BY_GROUP**：组不存在或无在线消费者 → `SYSTEM_ERROR`
  + `"no consumer for this group, ..."`；
- **UPDATE_CONSUMER_OFFSET**：无条件提交并 `SUCCESS`。

## 2. mq-rust 差异与处理

| 点 | 之前 | 现在 |
|---|---|---|
| 查询无记录 offset | 一律 `QUERY_NOT_FOUND` | 空队列（min≤0 且 max==0）→ `SUCCESS`+0；有数据 → `QUERY_NOT_FOUND`（对齐） |
| 消费者列表为空 | `SUCCESS` + 空列表 | `SYSTEM_ERROR` + 上游 remark（对齐） |
| 更新 offset | 非广播组提交、广播组跳过 | 保持不变（广播组 offset 由客户端本地维护，跳过提交不影响语义） |

## 3. 测试

`invalid_queue.rs` 新增：

- `consumer_list_without_consumers_is_an_error`：无消费者组查询 → `SYSTEM_ERROR`；
- `query_offset_distinguishes_empty_store_from_pending_history`：
  空队列首启 → `SUCCESS` offset 0；写入 1 条后再查 → `QUERY_NOT_FOUND`。

## 4. 验证

```text
cargo test --workspace → 360 passed
acceptance.sh quick → 全 PASS（TOTAL=360）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=360, round=R986)
```

## 5. 下一轮（R987）

1. 性能复核：tag_hash 计算与 consumer 管理对齐后的发送/拉取基线（`cpu_us_per_msg`）；
2. 继续对照 `Broker2Client`/`ClientManageProcessor` 等剩余处理器差异；
3. 业务矩阵与文档同步。
