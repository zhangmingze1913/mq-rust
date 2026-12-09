# R966 · 负载预热、index-log 二进制编码与四组负结果

> 日期：2026-12-10
> 目标：继续压榨 48 连接平台期
> 结果：loadgen 增加预热；index-log 由 serde_json 改为紧凑二进制（向下兼容旧 JSON）；
> 其余四组候选（写回线程、group-commit、commitlog 格式、队列数）均为中性或负收益。

---

## 1. 工具：负载预热

`mq-loadgen --warmup N`：计时前先用 4 连接 × 16 在途跑 N 条，消除"批次首跑偏慢"的系统性偏差
（此前多次出现首跑低 15–20%，污染 A/B 结论）。

## 2. 负结果（同批对照）

| 候选 | 结果 |
|---|---|
| index 写回线程（`MQ_INDEX_WRITE_BEHIND=1`） | **42–44k vs 99–110k**，慢 2.4 倍：单写线程成为新瓶颈，回退 |
| `--group-commit` | 107,991 vs 110,253 中位，无收益 |
| `--commitlog-format rocketmq` | 110,192 vs 111,049 中位，无收益 |
| 队列数 4 vs 8（loadgen 与 broker 同步） | 107,123 vs 112,930 中位，4 略优 |
| 连接 64 × 64 在途 | 81,366 TPS，较 48 连接（116,288）明显下降 |

## 3. 优化：index-log 二进制编码

- 旧：每条消息 `serde_json::to_vec(&(msg_id, topic, queue_id, offset))` 再写日志（多份分配 + 格式化）；
- 新：`encode_index_record` 手工二进制（`0x02`、u16 长度前缀字符串、i32/i64），容量一次分配；
- 读取：`decode_index_record` 同时接受新格式与旧 JSON（`{` 或 `[` 开头），**旧 store 可直接启动**；
- 单测：`index_log_records_roundtrip_binary_and_legacy_json`（测试总数 350 → **351**）。

48 连接、预热 20k、200k 条的同批对照：

| 运行 | TPS |
|---|---|
| 旧 JSON 默认（R965 树） | 115,084 / 116,288（中位 115,686） |
| 二进制 index-log | 117,587（可与旧树同批比较的一轮） |
| `--no-index-log` 上限 | 118,282 / 120,491 |

与无日志上限的差距从约 4.2% 收窄到约 2.4%；仍保留索引日志能力（lazy index 重建依赖它）。

## 4. 验证

```text
cargo test --workspace → 351 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=351）
java-matrix（4.9.8）→ 27/27
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=351, round=R966)
```

## 5. 下一轮（R967）

1. index file 仍是剩余最大组件（关闭约 +9%）：评估分片或写合并（注意查询可见性）；
2. CQ 每消息写入批量化；
3. 所有 A/B 带 `--warmup`，≥3 对交替。
