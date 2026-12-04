# R632 · 非法 queueId 返回 `MESSAGE_ILLEGAL`（不再断连）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) R631 遗留
> 结果：`SEND_MESSAGE`/`SEND_MESSAGE_V2` 对越界 `queueId` 返回 `MESSAGE_ILLEGAL` 响应并保留连接；R631 的 4.9.8 SDK 冒烟可继续复用同一连接。测试 228 → 229。

---

## 1. 问题（R631 实际踩到）

4.9.8 SDK 按路由选择了 `queueId=2`，而 broker 只有 2 个队列（0/1）时：

```text
broker: invalid argument: queue id 2 out of range for topic SdkSmokeTopic
client: RemotingTooMuchRequestException: sendDefaultImpl call timeout
```

原因：`store.append` 返回 `MqError::Invalid`，`handle_command` 把它当 I/O 错误向上传播，连接任务直接关闭 socket；客户端收不到任何响应，只能等 `sendMsgTimeout`。

## 2. 修复（`crates/mq-broker/src/server.rs`）

在 `SEND_MESSAGE`/`SEND_MESSAGE_V2` 解析请求后立即校验：

```rust
if queue_id >= config.store.queue_nums() {
    return Ok(Some(
        RemotingCommand::response(response_code::MESSAGE_ILLEGAL, opaque)
            .with_remark(format!(
                "queue id {queue_id} out of range for topic {} (queues={})",
                req.topic, config.store.queue_nums()
            )),
    ));
}
```

- 响应 code = `MESSAGE_ILLEGAL(13)`，opaque 与请求一致，remark 带 topic/queues；
- 连接保持可用，客户端可立即进行下一次发送或重试到合法队列。

## 3. 测试（+1，`tests/invalid_queue.rs`）

`out_of_range_queue_returns_message_illegal_and_keeps_connection`：
1. 启动 `--queues 1` 的 broker；
2. 发送 `queueId=5` → 断言 code=`MESSAGE_ILLEGAL`、remark 含 `out of range`；
3. **同一连接**再发 `queueId=0` → code=`SUCCESS`（证明没有断连）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 229 passed / 0 failed
tools/sdk-smoke-4x/run-smoke.sh → 3 发 3 收，SDK4_SMOKE_OK（回归仍绿）
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `SEND_BATCH_MESSAGE` | 批量发送仍走原路径，越界会返回同样的 store 错误（未单独校验） |
| gRPC SendMessage | 5.x 路径的 message queue 由 QueryRoute 保证，未加同类校验 |
| 其他 `MqError::Invalid` | `PULL_MESSAGE` 等仍有“错误即断连”的路径，后续可统一改成错误响应 |

## 5. 下一步

- R633：统一 `handle_command` 的“可返回错误”语义（把 `MqError::Invalid` 映射为对应 response code 而不是关闭连接），覆盖 PULL/QUERY 等；
- 或继续 5.x QueryRoute 字段级 diff。
