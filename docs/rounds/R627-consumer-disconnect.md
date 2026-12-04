# R627 · 消费者断连清理与重平衡通知

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G5 收尾（R626 未覆盖项）
> 结果：消费者 TCP 连接异常断开（未发 `UNREGISTER_CLIENT`）时，broker 清理 `ConsumerConnections` 并向同组剩余成员推送 `NOTIFY_CONSUMER_IDS_CHANGED(40)`。测试 226 → 227。

---

## 1. 问题

R626 只在**显式** `UNREGISTER_CLIENT` 时移除消费者并通知；进程崩溃/网络断开时条目会残留：

- `ConsumerConnections` 里保留失效 sender（`others` 仍会尝试推送）；
- 组内其它消费者收不到重平衡通知，队列分配长期倾斜。

## 2. 实现

### 2.1 `ConsumerConnections::remove_sender`

```rust
pub fn remove_sender(&self, sender: &UnboundedSender<RemotingCommand>)
    -> Vec<(String, String)>   // 被移除的 (group, clientId)
```

按 `same_channel` 匹配连接，一次性移除该连接登记的所有 `(group, client)` 并返回它们。

### 2.2 连接关闭清理（`server.rs::handle_connection`）

- 新增 `cleanup_consumer_connection(config, sender)`：
  - `remove_sender` 得到 `(group, client_id)`；
  - 对每个组构造 code 40（ext `consumerGroup`）推送给 `others(group, client_id)`；
  - 记录 `consumer ids changed (disconnect)` 日志；
- 触发点：
  - 读缓冲返回 `n == 0`（对端正常关闭）；
  - 读错误（`read_buf` 返回 `Err`）——先清理再返回错误。

## 3. 测试（+1，`tests/notify_consumer_ids.rs`）

`consumer_disconnect_notifies_group_members`：
1. A、B 依次心跳加入同组（B 加入时 A 已收到一次 code 40）；
2. 直接 `drop(B)` 关闭连接，**不发送** `UNREGISTER_CLIENT`；
3. A 收到第二次 code 40（`consumerGroup=notify-group`），证明断连清理生效。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 227 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| gRPC 消费者 | 走 `MessagingSvc` 的客户端由 TTL（`MQ_GRPC_CLIENT_TTL_MS`）清理，不发 Remoting code 40 |
| 帧解码错误路径 | `decode_frame` 出错时直接返回错误，未执行清理（可后续补） |
| 锁释放 | 断连不主动释放该 client 的 `LOCK_BATCH_MQ` 锁，依赖 30s TTL |
| 通知语义 | 仍只带 `consumerGroup`（与 4.9.8 一致） |

## 5. 下一步

- R628：断连时立即释放该 clientId 的批量锁并再发一次通知（把锁与连接生命周期绑定），或转 5.x SDK 冒烟 / 容器矩阵（Kiri/K8s）。
