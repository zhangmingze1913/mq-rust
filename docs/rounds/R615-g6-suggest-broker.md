# R615 · 4.9.8 `suggestWhichBrokerId` 读扩散（G6/M4）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) G6（M4）
> 结果：PULL_MESSAGE 响应不再固定 `suggestWhichBrokerId=0`；开启 `slaveReadEnable` 且有积压时，指向 `whichBrokerWhenConsumeSlowly`（默认 1）。测试 208 → 210。

---

## 1. 上游语义（release-4.9.8 `PullMessageProcessor`）

```java
if (getMessageResult.isSuggestPullingFromSlave()) {
    responseHeader.setSuggestWhichBrokerId(subscriptionGroupConfig.getWhichBrokerWhenConsumeSlowly());
} else {
    responseHeader.setSuggestWhichBrokerId(MixAll.MASTER_ID);
}
...
if (brokerConfig.isSlaveReadEnable()) {
    if (getMessageResult.isSuggestPullingFromSlave()) { ...suggest = whichBrokerWhenConsumeSlowly... }
    else { suggest = subscriptionGroupConfig.getBrokerId(); }
}
```

- `MixAll.MASTER_ID = 0`；
- `SubscriptionGroupConfig.brokerId` 默认 0、`whichBrokerWhenConsumeSlowly` 默认 1；
- 只有 **master 且 `slaveReadEnable`** 才会把消费重定向到从节点。

## 2. 实现（`crates/mq-broker/src/server.rs`）

- `pull_response(...)` 新增 `suggest_which_broker_id` 参数并写入 `suggestWhichBrokerId` ext；
- 新增环境开关（与既有 `MQ_LONG_POLL_MAX_MS` 风格一致）：
  - `MQ_SLAVE_READ_ENABLE`（默认 false，对应 4.9.8 `slaveReadEnable` 默认值）；
  - `MQ_WHICH_BROKER_WHEN_CONSUME_SLOWLY`（默认 1）；
- `pull_suggest_broker_id(next_begin, max_offset)`：
  - 开启且 `max_offset > next_begin`（仍有积压）→ `whichBrokerWhenConsumeSlowly`；
  - 否则 → `0`（master）。
- `PULL_OFFSET_MOVED` 分支保持 `suggest=0`（与上游“仅在拿到 GetMessageResult 后设置”一致）。

**近似说明**：上游 `isSuggestPullingFromSlave` 由 `DefaultMessageStore` 依据 slave 同步位点判断；mq-rust 未跟踪 slave 位点，本轮以“队列仍有积压”作为 `suggestPullingFromSlave` 的代理判断，已在文档标注。

## 3. 测试（+2）

新增 `crates/mq-broker/tests/suggest_broker.rs`（真实 broker + 原始 Remoting）：

| 场景 | 断言 |
|---|---|
| `MQ_SLAVE_READ_ENABLE=1`，2 条消息，pull offset=0（剩 1 条积压） | `suggestWhichBrokerId == 1` |
| 同一 broker，pull offset=2（已追平） | `suggestWhichBrokerId == 0` |
| 不设置 `MQ_SLAVE_READ_ENABLE`，pull offset=0 | `suggestWhichBrokerId == 0` |

原有 `pull_response_carries_offset_fields` 单测同步更新（显式传 0）。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 210 passed / 0 failed
```

## 4. 未覆盖

| 项 | 说明 |
|---|---|
| slave 位点判断 | 用“积压”近似 `isSuggestPullingFromSlave`，未对比主从同步位点 |
| 分组级配置 | `whichBrokerWhenConsumeSlowly`/`brokerId` 未按 `SubscriptionGroupConfig` 逐组读取（全局默认/环境变量） |
| SLAVE 角色拉取 | 未实现 4.9.8 “slave 未开 slaveReadEnable 时返回 PULL_RETRY_IMMEDIATELY” 的分支 |
| 持久化配置 | 开关仅环境变量，未进 `broker.conf` |

## 5. 下一步

- R616：M7 性能基线（发送/拉取吞吐与 P99 延迟基准脚本 + 结果记录），或 SLAVE 角色拉取分支与 group 级扩散配置。
