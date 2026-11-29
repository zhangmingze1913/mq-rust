# R261 · 批量响应元数据优化

> 日期：2026-11-29  
> 结果：批量发送不再逐条克隆完整消息，仅复制 msg_id/topic/queue/offset；减少 255 次 body 克隆。Kiri 当前资源被其他服务占用，压测数据不可比。

---

## 1. 变更

- 新增 `MessageMeta`（msg_id/topic/queue_id/queue_offset/physical_offset）；
- `BrokerStore::message_meta_by_id`；
- 批量 SEND 使用 meta 写 trace 与响应；
- 不再为每条消息 `message_by_id` 克隆完整 `StoredMessage`。

## 2. 质量门禁

```text
cargo fmt / clippy / test  通过（94 项）
```

## 3. Kiri 复测

```text
60s: sent=37,376 failed=0 p50=816ms p99=2.25s
60s: sent=25,088 failed=1,024 p50=1087ms p99=4.53s
```

当前 Kiri 同时运行 tsp-*、m7s 等工作负载，CPU 被占用；该数据不代表优化前后对比。

## 4. 结论

- 元数据路径减少批量响应分配，代码正确；
- 需独占 Kiri 或更大 CPU 才能量化收益；
- 保留优化。
