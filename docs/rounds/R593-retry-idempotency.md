# R593 · 重试幂等：客户端复用 UNIQ_KEY

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M5/客户端正确性（承接 R592）
> 结果：`Producer::send` 在整个重试循环中**只生成一次客户端消息 ID**，每次尝试都带同一个 `UNIQ_KEY`；配合 broker 既有的 msgId 幂等（`duplicate_msg_id_is_idempotent`），R592 引入的重试从 at-least-once 收敛为**幂等**。测试 183 → 184。

---

## 1. 问题

R592 让 `send` 最多尝试 3 次，但 `try_send` 内部每次 `new_msg_id()` 都生成新的 `UNIQ_KEY`：

- 若第一次尝试其实已在 broker 落盘、只是响应丢失，重试会被当作**新消息**再写一条；
- RocketMQ 客户端的做法是：客户端生成唯一 `UNIQ_KEY`（`MessageConst.PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX`），broker 按它去重。

仓库里 broker 侧已有 `duplicate_msg_id_is_idempotent`（相同 msgId 二次发送不重复入库），所以缺的只是客户端保持 ID 稳定。

## 2. 实现（`crates/mq-client/src/lib.rs`）

- `send`：循环前 `let msg_id = mq_protocol::message::new_msg_id();`，把 `&msg_id` 传入每次 `try_send`；
- `try_send(&self, message, msg_id)`：properties 使用传入的 ID（不再内部生成）；
- 队列轮转、路由失效逻辑不变。

## 3. 测试（+1）

`send_retries_reuse_the_same_message_id`：
- fake broker 第一次返回 `SYSTEM_BUSY(2)`、第二次返回成功；
- 捕获两次请求的 `ext["i"]`（properties）；
- 断言两次 `UNIQ_KEY` 完全相同（且存在），返回 `msgId = same-id`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 184 passed / 0 failed
```

## 4. 语义与边界

| 场景 | 行为 |
|---|---|
| 首次成功 | 正常返回 |
| 首次超时/失败但 broker 已落盘 | 重试带相同 UNIQ_KEY → broker 幂等，不重复 |
| broker 侧去重依据 | 现有实现按 msgId（`store.msg_index`）判重 |
| 去重窗口 | 受 retention 影响：msgId 索引随消息清理后不再判重（RocketMQ 同样受存储窗口约束） |
| 未做 | 服务端把 `UNIQ_KEY` 与 broker 分配的 `msgId` 分开（当前复用 msgId）；批量发送重试的逐条 ID 稳定性 |

## 5. 下一步

- R594：尝试 5.x gRPC 数据面（已取得 `apache/rocketmq-apis` v2 的 `definition.proto`/`service.proto` 字段定义；需要 protoc 或手写 prost 消息 + tonic 服务）——先做 `MessagingService.SendMessage`/`ReceiveMessage` 最小闭环。
