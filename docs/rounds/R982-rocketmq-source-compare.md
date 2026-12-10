# R982 · 对照 RocketMQ 源码补齐消息校验（354 项）

> 日期：2026-12-10
> 目标：阅读 Apache RocketMQ 4.9.8 源码，对比 mq-rust 功能并补齐差异。
> 结果：Remoting/gRPC 命令覆盖完整；补齐 4.9.8 **topic 长度 ≤127 字节** 与
> **properties ≤32 KiB** 校验（单发+批量），测试 353 → **354**；矩阵 36/36、5.x 7/7。

---

## 1. 源码对比范围

- `RequestCode.java`（4.9.8 全部命令）对照 broker/namesrv 已处理集合；
- `AbstractSendMessageProcessor.msgCheck/msgContentCheck` 与
  `SendMessageProcessor` 的发送路径；
- `rocketmq-apis` 的 `service.proto`（5.x 17 个 RPC）。

详见 [docs/57](../57-RocketMQ源码对比.md)。

## 2. 发现并补齐的差异

RocketMQ 在 `msgContentCheck` 中拒绝：

- topic 长度 > `Byte.MAX_VALUE`（127 字节）→ `MESSAGE_ILLEGAL`；
- properties 字符串 > `Short.MAX_VALUE`（32767）→ `MESSAGE_ILLEGAL`。

mq-rust 此前都未校验，超大 topic/properties 会进入存储。现已在 SEND_MESSAGE/V2 与
SEND_BATCH_MESSAGE 分支补齐（批量逐条检查 properties），返回 `MESSAGE_ILLEGAL` 并保留连接。

回归测试：`invalid_queue.rs::oversized_topic_and_properties_follow_rocketmq_limits`。

## 3. 保留的差异（记录）

- 负 queueId：mq-rust 固定 queue 0（上游随机）——确定性考虑；
- queueId 越界：`MESSAGE_ILLEGAL`（上游 `SYSTEM_ERROR`）——R632 的客户端可用性取舍；
- CQ tag_hash 固定 0，标签过滤在 pull 时基于 properties；
- 长轮询上限 500ms；
- 消息体 4 MiB 上限未强制（待 R983）。

## 4. 验证

```text
cargo test --workspace → 354 passed
acceptance.sh quick → 全 PASS（TOTAL=354）
java-matrix（4.9.8）→ 36/36
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=354, round=R982)
```
