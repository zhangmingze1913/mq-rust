# R633 · 命令错误统一返回响应（不再断连）

> 日期：2026-12-05
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) R632 遗留
> 结果：`handle_command` 的任何错误都转换为带 response code 的响应（含长轮询 PULL 的异步路径），连接保持可用；补充 malformed 请求测试。测试 229 → 230。

---

## 1. 问题

R632 只修了 `SEND_MESSAGE` 的越界 queueId。更普遍的问题是：`handle_command` 返回 `Err` 时，连接任务把它当 I/O 错误：

```rust
let resp = handle_command(cmd, &config, &tx, peer)
    .await
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
```

→ 直接关闭 socket。4.9.8 客户端只能等到请求超时；例如 V2 用了 V1 的 header key（缺 `a`）时会得到 `protocol error: missing ext field a` 并断连。

## 2. 修复（`crates/mq-broker/src/server.rs`）

新增统一错误响应：

```rust
fn command_error_response(err: MqError, opaque: i32) -> RemotingCommand {
    let code = match &err {
        MqError::Invalid(_) | MqError::Protocol(_) => response_code::MESSAGE_ILLEGAL,
        MqError::NotFound(_) => response_code::QUERY_NOT_FOUND,
        _ => response_code::SYSTEM_ERROR,
    };
    ...
    RemotingCommand::response(code, opaque).with_remark(err.to_string())
}
```

调用点：

- 普通命令：`Err(err) => Some(command_error_response(err, opaque))`（oneway 仍不发送响应，但不再断连）；
- 长轮询 `PULL_MESSAGE` 的 spawned 任务：`Err` 也通过 `tx` 发回错误响应。

## 3. 测试（+1，`tests/invalid_queue.rs`）

`malformed_send_is_answered_and_connection_survives`：
1. 用 `SEND_MESSAGE_V2` + V1 的长 header key 制造解析失败；
2. 断言响应 code = `MESSAGE_ILLEGAL`（remark 含 `missing ext field a`）；
3. **同一连接**再发合法 V1 send → `SUCCESS`。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 230 passed / 0 failed
```

> 备注：并行跑全工作区时 `grpc_topic_authorization` 偶发失败（单独/整套 gRPC 复跑 5+3 次均通过），属既有 ACL 测试在负载下的抖动；本轮重跑全量后 230 全绿。

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 帧解码失败 | 长度/序列化类型错误仍在 `decode_frame` 阶段关闭连接（无法可靠取 opaque） |
| 部分副作用后报错 | 例如 append 成功但 CQ 写失败，客户端收到 `SYSTEM_ERROR`，需自行重试（可能重复） |
| oneway | 不写响应（协议如此），仅不断连 |
| 错误码细分 | `Store` 一律 `SYSTEM_ERROR`；后续可按 4.9.8 细化（如 `SLAVE_NOT_AVAILABLE`） |

## 5. 下一步

- R634：5.x QueryRoute 字段级 diff（继续 G18）或把 4.9.8 SDK 冒烟接入脚本化回归（`scripts/` 一键）。
