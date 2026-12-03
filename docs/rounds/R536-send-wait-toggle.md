# R536 · 可选跳过 wait_applied（`MQ_SEND_WAIT_APPLIED=0`）

> 日期：2026-12-03  
> 结果：发送路径在 Raft `client_write` 返回后，可选不等待本地 apply 再回 ack；默认仍等待。

---

## 1. 背景

发送路径：

```text
raft.write(command).await      // 已提交到 quorum
wait_applied(store, msg_id)    // 每 5ms 轮询本地 apply，最多 2s
```

R527/R529 的 600s 中 `writer_recv` 与 p99 高，客户端 3s 超时导致失败。消息此时已在 Raft 提交，但本地状态机 apply 滞后。

## 2. 变更

```rust
raft.write(command).await?;
if std::env::var("MQ_SEND_WAIT_APPLIED").as_deref() == Ok("0") {
    msg                    // 不等待 apply，直接回 ack
} else {
    wait_applied(...)      // 默认行为
}
```

- 默认：等待本地 apply，保证发送成功后立即可查；
- `=0`：提交即 ack，降低发送延迟，牺牲“立即可查”窗口。

## 3. 语义

- `raft.write` 已在 quorum 持久化，ack 后不会丢；
- 紧随其后的消费/查询可能短暂看不到；
- 适合压测/高吞吐，默认保持强可查。

## 4. 验证

```text
workspace: 140 项通过
cargo fmt / clippy: 通过
```

## 5. 待验证

- 600s 下失败数是否下降；
- 发送后立即消费是否出现未命中；
- 是否应把默认改为 0。

## 6. 质量门禁

```text
cargo fmt / clippy / test  通过（140 项）
```
