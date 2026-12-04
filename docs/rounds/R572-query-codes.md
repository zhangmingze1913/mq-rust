# R572 · M1.3：查询类请求码补齐（29/32/33）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M1 第 3 项（G5）
> 结果：实现 RocketMQ 4.9.8 的 `SEARCH_OFFSET_BY_TIMESTAMP(29)`、`GET_EARLIEST_MSG_STORETIME(32)`、`VIEW_MESSAGE_BY_ID(33)`，并补 3 个测试；`cargo test` 144 → 147，全绿。

---

## 1. 上游语义（4.9.8 / develop 核对）

| 码 | 处理位置 | 请求 extFields | 响应 |
|---|---|---|---|
| 29 | `AdminBrokerProcessor#searchOffsetByTimestamp`（4.9.8 在 `QueryMessageProcessor` 之外由 admin 处理器路由） | `topic`、`queueId`、`timestamp` | ext `offset`；`timestamp < 0` 表示“当前 max offset” |
| 32 | `AdminBrokerProcessor#getEarliestMsgStoretime` | `topic`、`queueId` | ext `timestamp`（无消息为 -1） |
| 33 | `QueryMessageProcessor#viewMessageById` | `offset`（commitlog 物理偏移，由 offsetMsgId 解码得到） | body = 单条消息原始编码；找不到返回 `SYSTEM_ERROR` + remark |

参考：`apache/rocketmq@develop` `broker/.../processor/AdminBrokerProcessor.java:1297,1510,2285`、`QueryMessageProcessor.java:126`；4.9.8 `remoting/.../RequestCode.java` 中 `SEARCH_OFFSET_BY_TIMESTAMP=29`、`GET_EARLIEST_MSG_STORETIME=32`、`VIEW_MESSAGE_BY_ID=33`。

---

## 2. 实现

| 层 | 变更 |
|---|---|
| `mq-protocol/src/header.rs` | 新增 `SearchOffsetRequest/Response`、`EarliestStoreTimeRequest/Response`、`ViewMessageRequest` 的 `from_ext`/`apply` |
| `mq-broker/src/store.rs` | 新增 `offset_by_timestamp`（负时间 → max offset；早于首条 → min offset；晚于末条 → max offset；空队列 → base）、`earliest_store_time`（空为 -1）、`find_by_physical` |
| `mq-broker/src/server.rs` | 三个请求码分发；29/32/33 归入 ACL `READ` 动作 |

`VIEW_MESSAGE_BY_ID` 复用已有 `physical_index`（写入时登记 `physical_offset → topic/queue/offset`），返回 `StoredMessage::encode()`，与 4.9.8 的“单条消息原始字节”一致。

---

## 3. 测试

新增 3 个：

- `timestamp_queries_and_physical_lookup`（store）：覆盖 32 的空/非空、29 的边界（早于首条、精确命中、区间中、晚于末条、负值、未知 topic）、33 的命中与未命中。
- `parses_search_offset_request`（protocol）：ext 解析 + 响应 `offset`。
- `parses_earliest_store_time_and_view_message`（protocol）：两个请求头 + `timestamp=-1` 响应。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 147 passed / 0 failed
```

---

## 4. 与 1:1 的剩余差距（G5 内）

| 项 | 状态 |
|---|---|
| 29 / 32 / 33 | ✅ 本轮完成 |
| 39 `CHECK_TRANSACTION_STATE` 入站 | ❌ 仅出站（Broker 回查生产者），未接入 broker 处理 |
| 40 `NOTIFY_CONSUMER_IDS_CHANGED` | ❌ 缺失（客户端重平衡通知） |
| 管理面 10+ 码（22/23/224/303/307/315/317/321/328/329） | ❌ 属 M5 |

**语义差异**：29 的实现基于队列内存消息扫描（O(n)），RocketMQ 基于 ConsumeQueue 二分（O(log n)）。在 M3 存储格式对齐、M7 性能阶段再替换为 CQ 二分；当前队列规模下可接受，且已在计划中登记为技术债。

---

## 5. 下一步

- R573：M1.1 刷盘语义（`--flush-disk-type sync|async` 语义化、组提交、`FLUSH_DISK_TIMEOUT`、CQ/Index fsync）。
- 随后补 39 入站与 40，再进入 M2（NameServer 动态路由）。
