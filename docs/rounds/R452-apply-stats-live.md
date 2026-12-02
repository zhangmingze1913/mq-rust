# R452 · apply 统计实测：256 条/批，约 210–277µs/条

> 日期：2026-12-02  
> 结果：60s 压测 80,128 条，315 个 apply 批次，每批恰好 256 条；leader 平均 53.7ms/批、210µs/条，follower 70.8ms/批、277µs/条。

---

## 1. 结果

```text
sent=80,128
failed=512
received=80,640
p50=185ms
p99=2,932ms
```

## 2. apply 统计

| broker | apply_batches | apply_messages | apply_micros | µs/msg | ms/batch |
|---|---|---|---|---|---|
| mq-broker-1（leader） | 315 | 80,640 | 16,918,456 | 210 | 53.7 |
| mq-broker-2 | 315 | 80,640 | 22,316,678 | 277 | 70.8 |
| mq-broker-3 | 315 | 80,640 | 20,029,456 | 248 | 63.6 |

- 每批 80,640/315 = 256 条，批次大小稳定；
- leader apply 60s 内累计 16.9s，约 28% 单核时间；
- follower 累计 20–22s，约 33–37%。

## 3. 判断

- apply 是显著成本，但不是全部（Raft 复制/序列化另计）；
- 256 条批次已打满；
- 下一步应看 apply 内部：commitlog 写、CQ、index、dedup。

## 4. 边界

- 单次 60s；
- 未统计单条 applier；
- 未分离 commitlog fsync 与索引。

## 5. 质量门禁

```text
workspace: 134 项通过（代码未变）
```
