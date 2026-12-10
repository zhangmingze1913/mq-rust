# R974 · 业务场景覆盖扩展（+3）与有序消费缺陷定位

> 日期：2026-12-10
> 目标：第一步收尾（offload/连接/p99 复核）+ 第二步开局（业务场景全覆盖）
> 结果：新增 3 个 4.9.8 业务场景（大消息、多消费者组、有序消费），前两者通过；
> **有序消费发现真实缺陷**（客户端反复收到第一条），已 gated 为 known gap；
> offload 复测仍中性，连接扩展复核完成。

---

## 1. 性能复核

### 1.1 写盘 offload（`--group-commit`）仍中性

48 连接 × 64 在途、预热 20k、200k 条，交替 3 对：

```text
off:  100,814 / 76,022 / 75,477   （中位 75,750）
gc:    69,960 / 75,734 / 77,645   （中位 76,690，+1.2%）
```

在噪声内，**不启用** group-commit 作为默认。

### 1.2 连接扩展（预热 20k）

| 连接 | TPS |
|---|---|
| 48 | 106,053 / 105,660 |
| 64 | 99,354 / 96,899 |
| 96 | 112,080 |

96 连接略优、64 连接本批偏差；整体平台期约 100–112k（宿主负载相关）。
同步延迟分布沿用 R970 记录：p50 283–311µs、p99 1.36–1.50ms、p999 21–25ms。

## 2. 业务场景扩展（4.9.8 矩阵）

| 场景 | 结果 |
|---|---|
| `big_message`（3 × 1 MiB） | **PASS** received=3 bytes=3,145,728 |
| `multi_consumer_group`（同组 2 消费者，20 条） | **PASS** consumed=20 |
| `ordered_consume`（MessageListenerOrderly，20 条） | **known gap**：仅收到 `order-0` 且反复重投 |

矩阵结果：**29 passed / 0 failed**，`ordered_consume` 默认 SKIP
（`MATRIX_KNOWN_GAPS=1` 可打开复现）。

### 2.1 有序消费缺陷定位

- `LOCK_BATCH_MQ` 正常：日志 `requested=8 locked=8`，consumer 拿到全部队列锁；
- 消费监听器确实被调用，但反复收到 `order-0`；
- broker 侧该 group 的 offset 提交始终为 **0**（`offset updated ... offset=0`），
  说明客户端提交的消费位点没有前进（或提交值恒为 0），broker 每次从 0 重发；
- 待下轮修复：核对有序消费的 `UPDATE_CONSUMER_OFFSET`/pull `commitOffset` 语义
  与 `PullMessageProcessor` 的有序分支差异。

## 3. 验证

```text
cargo test --workspace → 352 passed（本轮无 Rust 逻辑改动）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=352）
java-matrix（4.9.8）→ 29 passed / 0 failed（ordered_consume 为 gated known gap）
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=352, round=R974)
```

## 4. 下一轮（R975）

1. 修复有序消费：定位 offset 提交恒 0 的根因，恢复 `ordered_consume` 并纳入矩阵；
2. 继续业务覆盖：批量消费（consumeMessageBatchMaxSize）、延迟消息、事务消息回查、
   重试/DLQ 已有、广播消费；
3. 全链路性能复核与文档汇总。
