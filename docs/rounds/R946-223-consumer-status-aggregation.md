# R946 · 223 语义修正：broker 用 221 聚合消费者状态

> 日期：2026-12-08
> 目标：补齐与 4.9.8 的最后语义差异（221/223 方向），同步测试与性能，验证后提交
> 结果：223 由"原样转发"改为 4.9.8 语义（broker 向组内每个消费者发 **221**，聚合 `consumerTable`）；新增多消费者聚合测试，测试 **343** 项；quick 全绿。

---

## 1. 差异确认（javap 对照真实 jar）

| 依据 | 内容 |
|---|---|
| `rocketmq-broker-4.9.8.jar` → `Broker2Client.getConsumeStatus` | 构造 `GetConsumerStatusRequestHeader(topic, group)` → `createRequestCommand(221, header)` → 对组内每个 channel `invokeSync(5000ms)` → 取响应 `GetConsumerStatusBody.messageQueueTable` 写入 `consumerTable[clientId]` |
| `rocketmq-client-4.9.8.jar` → `ClientRemotingProcessor.getConsumeStatus` | 客户端处理 **221**，返回 `GetConsumerStatusBody{messageQueueTable}` |
| mq-rust 旧实现 | 把 223 原样转发给消费者（消费者只认 221，会返回不支持），且只转发单个连接 |

→ 221 是 **broker→客户端**方向；223 是 **admin→broker**入口。旧实现方向错误。

## 2. 实现

`crates/mq-broker/src/server.rs` 的 223 分支：

1. 读取 `consumerGroup` / `topic`；
2. `consumer_ids(group)` 为空 → `CONSUMER_NOT_ONLINE`（对齐 4.9.8）；
3. 遍历组内每个 clientId，复用 `forward_to_consumer` 发送 **221**（ext：consumerGroup/topic/clientId/clientAddr，5s 超时）；
4. 解析每个响应的 `messageQueueTable`，写入 `consumerTable[clientId]` 并合并到顶层 `messageQueueTable`；
5. 返回 `{"consumerTable": {...}, "messageQueueTable": {...}}`。

## 3. 测试

- 更新 `consumer_running_proxy.rs::invoke_broker_to_get_consumer_status_is_proxied`：模拟消费者应答 **221**，断言聚合结果；
- 新增 `consumer_status_aggregates_multiple_consumers`：两个消费者、不同队列偏移，断言 `consumerTable` 同时包含两者；
- 新增测试需处理 broker 在第二个心跳后下发的 `NOTIFY_CONSUMER_IDS_CHANGED(40)`，对其应答后再等待 221。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 343 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0, TOTAL=343）
acceptance.sh full  → + migrate_100k 全 PASS（ACCEPTANCE_OK mode=full, FULL_EXIT=0）
docs consistency → OK (tests=343, round=R946)
```

## 5. 性能

改动仅在 admin 分支（223）、不在 SEND/PULL 热路径；沿用 R945 的 release 冒烟
（异步 14,430 TPS，0 失败；与 R943 区间一致）。

## 6. 覆盖率结论

4.9.8 的 95 个请求码中：

- **入站 92 个全部有处理**；
- 221、326 为 broker→客户端方向（本轮 221 已作为出站使用、326 自 R833 出站）；
- 301 无 FilterServer 架构，不适用。

详见 [docs/50](../50-4.9.8功能差异复核.md) §3–§4。
