# R625 · 真实 `LOCK_BATCH_MQ` 批量锁（G11）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G11（R623 复核 P1）
> 结果：`LOCK_BATCH_MQ` 不再原样回显 `mqSet`，改为 broker 侧 `(topic, queueId)` 锁表；冲突时只返回成功锁定的子集，`UNLOCK_BATCH_MQ` 按 clientId 释放。测试 224 → 225。

---

## 1. 上游语义（4.9.8 `RebalanceLockManager`）

- 锁 key 为 `topic@queueId`（**不含 consumerGroup**，同一 broker 上跨组共享，这是 4.9.8 的既有行为）；
- 每条锁记录 `clientId` 与过期时间，默认存活 30s（`rebalanceLockMaxLiveTime`）；
- `tryLockBatch`：逐条判断「无锁 / 已过期 / 持有者是同一 clientId」→ 成功并刷新过期时间，否则跳过；
- 返回 `LockBatchResponseBody{lockOKMQSet}`；
- `unlockBatch`：释放该 clientId 持有的指定 `mqSet`。

## 2. 实现（`crates/mq-broker/src/server.rs`）

- 新增 `pub type RebalanceLocks = Arc<Mutex<HashMap<(String, i32), (String, i64)>>>` 与 `new_rebalance_locks()`；`BrokerConfig` 增加 `rebalance_locks` 字段（`main.rs` 初始化）；
- `LOCK_BATCH_MQ`：
  1. 解析请求体 JSON（`clientId`、`mqSet[{topic,queueId}]`）；
  2. 先清理 `expire_at <= now` 的旧锁；
  3. 逐条判断并写入新锁（刷新 `now + ttl`），成功者加入 `lockOKMQSet`；
  4. TTL 默认 30s，`MQ_LOCK_TIMEOUT_MS` 可覆盖（运维/测试）；
- `UNLOCK_BATCH_MQ`：仅当持有者等于请求 `clientId` 时删除，避免误释放他人锁。

## 3. 测试（+1，`tests/rebalance_lock.rs`）

真实 broker + 两个 Remoting 连接（client-a / client-b），队列数 2：

1. A 锁 queue 0 → 返回 1；
2. B 锁 queue 0 → 返回 **0**（A 持有）；
3. B 锁 queue 1 → 返回 1；
4. A 解锁 queue 0 后，B 锁 queue 0 → 返回 1；
5. A 再锁 queue 0 → 返回 **0**（B 持有）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 225 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| `brokerName` 校验 | 请求里的 `brokerName` 未与当前 broker 比对，直接忽略 |
| 锁持久化 | 仅内存，broker 重启后全部释放（4.9.8 同样内存态） |
| 与顺序消费联动 | 锁只回答 rebalance 请求；消费端 `PULL_MESSAGE` 不检查锁归属 |
| 过期清理时机 | 仅在 lock 请求时惰性清理，无后台定时器 |
| 组维度 | 与上游一致不区分 group；若未来需要按组隔离需扩展 key |

## 5. 下一步

- R626：`NOTIFY_CONSUMER_IDS_CHANGED(40)` 常量 + 消费者列表变化时向组内其它消费者出站通知（P2），或锁与顺序消费的联动校验。
