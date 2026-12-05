# R644 · FIFO 消费不跳过"不可见队头"

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G18 收尾（R643 遗留）
> 结果：FIFO 消费组在队头消息未 ack（不可见）时**不再跳过**它去投递后面的消息，保证按 offset 串行；普通消费组仍跳过不可见消息。测试 237 → 238。

---

## 1. 问题

`receive_message` 的扫描逻辑对所有消费组一致：遇到 `invisible` 表里的消息就 `continue`，继续投递后续消息。对 FIFO 消费组来说这是**乱序**：队头失败/未确认时，后面的消息会被提前消费，破坏 FIFO 语义。

## 2. 实现（`crates/mq-broker/src/grpc.rs`）

- 新增 `is_fifo_group(config, group)`（CLI/配置列表优先，空列表回退 `MQ_GRPC_FIFO_GROUPS`）；
- `receive_message` 计算 `fifo_consumer`；
- 扫描时遇到不可见消息：
  - FIFO：`break` —— 不越过队头，直接返回空批次（长轮询继续等队头确认）；
  - 非 FIFO：保持原行为 `continue`（跳过失败消息，投递后续）。

配合服务端对 FIFO 组的 `receive_batch_size=1`，队列严格按 offset 串行。

## 3. 测试（+1）

`grpc_fifo_consumer_does_not_skip_an_invisible_head`：
1. 发送 fifo-0、fifo-1；
2. FIFO 组收到 fifo-0（invisible 60s）；
3. 立刻再 receive → **0 条**（不投递 fifo-1）；
4. `ChangeInvisibleDuration(0)` 后 receive → 重新拿到 **fifo-0**（仍排在 fifo-1 前）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 238 passed / 0 failed
tools/sdk-smoke/run-smoke.sh → Simple + Push + PushRetry + PushDlq 全部通过（SMOKE_EXIT=0）
```

## 4. 遗留

| 项 | 说明 |
|---|---|
| 并发吞吐 | FIFO 组严格串行会降低并行度（符合语义）；非 FIFO 不受影响 |
| 组级阻塞 | 以队列队头为准，未按 message group 细分（同一队列的其它组也会被队头阻塞） |
| 客户端超时 | 队头长时间未 ack 时，客户端会按长轮询超时重试（预期行为） |

## 5. 下一步

- R645：把 FIFO 组写入订阅组配置并暴露到管理面；或开始整理 5.x 覆盖矩阵与容器化（Kiri/K8s）验证材料。
