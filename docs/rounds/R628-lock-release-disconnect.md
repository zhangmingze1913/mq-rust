# R628 · 断连即时释放 `LOCK_BATCH_MQ` 锁

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G11 收尾（R625/R627 未覆盖项）
> 结果：消费者断开/注销时立刻释放其持有的批量锁，不再依赖 30s TTL；顺序消费的队列可被其它消费者立即接管。测试 227 → 228。

---

## 1. 问题

R625 的锁有 30s TTL，R627 只在断连时清理消费者登记与发通知，**没有释放锁**：

- 消费者进程崩溃后，其持有的 `(topic, queueId)` 锁仍保留最长 30s；
- 组内其它消费者在这段时间内无法接管队列（rebalance 会持续失败/空转）。

## 2. 实现（`crates/mq-broker/src/server.rs`）

```rust
fn release_client_locks(config: &BrokerConfig, client_id: &str) {
    let mut locks = config.rebalance_locks.lock().unwrap();
    locks.retain(|_, (holder, _)| holder != client_id);
}
```

调用点：

- `cleanup_consumer_connection`（R627 的断连清理）：对每个被移除的 `(group, client_id)` 调用一次；
- `UNREGISTER_CLIENT`：显式注销时同样释放。

锁 key 仍为 `(topic, queueId)`（与 4.9.8 `RebalanceLockManager` 一致），因此按 `clientId` 释放会覆盖该消费者在所有组/主题上的锁；日志 `released rebalance locks` 记录数量。

## 3. 测试（+1，`tests/rebalance_lock.rs`）

`disconnect_releases_client_locks`：
1. A、B 先后 `HEART_BEAT`（`client-a`/`client-b`，同组）；
2. A 锁 queue 0 → 1；B 锁 queue 0 → 0；
3. **直接 drop A 的连接**（不发 UNREGISTER）；
4. 轮询 ≤3s：B 再次锁 queue 0 → **1**（锁已随断连释放，而非等 TTL）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 228 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| 锁粒度 | 按 clientId 全量释放；若同一 client 同时持有多个组的锁，会一并释放（与上游 key 语义一致） |
| gRPC 消费者 | gRPC 路径不参与 `LOCK_BATCH_MQ`，无对应清理 |
| 通知时序 | 释放锁与 code 40 通知在同一清理流程内，未保证“先释放后通知”的严格顺序 |
| 半开连接 | 对端未发 FIN 时，只有心跳/读超时才能发现；当前无应用层心跳超时 |

## 5. 下一步

- R629：5.x SDK 冒烟（容器内 JDK + 官方 SDK 收发）或容器矩阵（Kiri/K8s）——当前最大缺口 G20；也可补应用层心跳超时清理半开连接。
