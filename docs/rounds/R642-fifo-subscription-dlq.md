# R642 · FIFO 订阅设置 + 消息组透传 + 官方 SDK DLQ 冒烟通过

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R641 遗留）
> 结果：按 `MQ_GRPC_FIFO_GROUPS` 为指定消费组返回 FIFO 订阅设置（`fifo=true`、批量 1）；消息组 `MESSAGE_GROUP` 在收发链路透传；官方 5.x **FIFO PushConsumer 失败 → DLQ 转发 → 从 `%DLQ%` 读回** 冒烟通过。测试 235 → 236。

---

## 1. FIFO 订阅设置（服务端）

5.x 客户端只有在 `Subscription.fifo=true` 时才走 FIFO 消费路径（含失败后转发 DLQ）。新增 broker 环境变量：

```text
MQ_GRPC_FIFO_GROUPS=group1,group2
```

`server_settings` 对命中名单的消费组返回：

- `fifo = Some(true)`
- `receive_batch_size = Some(1)`

其余组仍为 `fifo=false`、批量 32。

## 2. 消息组透传

- 发送：`rocketmq_properties` 把 `SystemProperties.message_group` 写入属性 `MESSAGE_GROUP`；
- 接收：`message_to_proto` 从属性中还原 `system_properties.message_group`，且不再把它当作用户属性暴露。

## 3. 官方 SDK DLQ 冒烟

`PushDlqSmoke`（消费组在 FIFO 名单内）：
1. 生产者发送带 `messageGroup` 的消息；
2. PushConsumer 连续 3 次返回 `FAILURE`（客户端按指数退避重投 1s→2s→4s）；
3. 超过 `maxAttempts` 后客户端调用 `ForwardMessageToDeadLetterQueue`；
4. 另一个 SimpleConsumer 从 `%DLQ%group` 读回同一 body。

实测：

```text
PUSH_DLQ_ATTEMPT attempt=1/2/3
PUSH_DLQ_READ dlq-body
PUSH_DLQ_SMOKE_OK
SMOKE_EXIT=0
```

`run-smoke.sh` 现在一条命令跑四个官方客户端：SimpleConsumer、PushConsumer、PushRetry、PushDlq，broker 启动时带 `MQ_GRPC_FIFO_GROUPS=dlq-smoke-group`。

## 4. 测试

- telemetry 测试：FIFO 组返回 `fifo=true`/批量 1，普通组返回 `fifo=false`/批量 32；
- 新增 `grpc_message_group_round_trips`：发送带 `message_group` 的消息，接收端 `system_properties.message_group` 一致，且不出现在 user_properties。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12 / JDK 17 / Maven 3.8.7
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 236 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → 四个客户端全部通过
```

## 4.1 附带：测试临时目录唯一性（抖动根因）

排查 `grpc_forward_to_dead_letter_queue` 偶发失败时发现：该测试与新 DLQ 测试使用**同一个临时目录 tag**（`grpc-dlq`），而 `temp_dir` 只用 `毫秒时间戳` 生成目录名——两个测试在同一毫秒启动时会**共享 store 根目录**，互相看到/删除对方的消息。

修复：`temp_dir` 改为 `纳秒 + 进程内自增序号`，并给新测试使用独立 tag（`grpc-dlq-forward`）。这也解释了此前多处“偶发”失败的真正来源（端口竞争是另一部分，已由启动标记修复）。

## 5. 遗留

| 项 | 说明 |
|---|---|
| 顺序保证 | 只把客户端切到 FIFO 模式；broker 未额外实现“同组消息串行可见”（依赖单条批量与 offset 顺序） |
| 设置来源 | FIFO 组来自环境变量，未接入 `--config-file` 或按订阅组配置 |
| 计数持久化 | `delivery_attempts` 仍为内存 |
| 并发 DLQ | 并发（非 FIFO）消费仍不会转发 DLQ，与 5.x 客户端行为一致 |

## 6. 下一步

- R643：把 FIFO 组配置接入 `--config-file`/订阅组配置；或实现同消息组的严格串行可见性。
