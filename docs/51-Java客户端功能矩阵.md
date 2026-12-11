# Java 客户端功能矩阵与缺陷修复（R947）

> 日期：2026-12-08
> 目标：用 Apache RocketMQ 官方 Java 客户端完整测试 mq-rust，实现缺陷，制定规划
> 工具：`tools/java-matrix`（官方 4.9.8 `rocketmq-client` + `rocketmq-tools`）
> 结果：27 个场景 **全部通过（27/27）**；R989 起矩阵扩展为 **38 场景（38/38）**，见 docs/54。，R955 起连续 3 次稳定；R947–R950 共修复 **10 个真实缺陷**；R951 release 性能复核无回归；测试 **349**。

---

## 1. 测试工具

```bash
tools/java-matrix/run-matrix.sh [namesrv-port]
# 启动全新 namesrv+broker（debug），mvn 构建后逐场景输出：
# MATRIX <name> PASS|FAIL <detail>
# MATRIX_SUMMARY passed=N failed=M
```

场景覆盖：topic/group CRUD、broker runtime/config、消费者状态（223→221）、
消费者/生产者连接列表（203/204）、发送+Push 消费、消费统计（208）、
`QUERY_TOPIC_CONSUME_BY_WHO`（300）、生产者表（328）、按时间重置位点（29/222）、
清理过期队列（306）、删除 topic（215）。

## 2. 首轮结果（修复前）

```text
passed=8 failed=9
失败：topic_list_contains, topic_stats_202, consumer_status_223_221,
      producer_connection_204, send_and_consume, consume_stats_208,
      query_topic_consume_by_who_300, reset_offset_by_time_29,
      topic_delete_215_216
```

## 3. 已修复缺陷（本轮实现）

| # | 缺陷 | 根因 | 修复 |
|---|---|---|---|
| 1 | `createTopic` 后 206 列表仍只有 TBW102 | broker 只在 30s 周期注册；namesrv 103 未把 body 的 topicConfigTable 合并进 206 的 topic 集合 | 17/215 触发 `register_kick` 立即注册；namesrv 注册时同步 `state.topics` |
| 2 | 202 `mqadmin stats` 报 "Not found the topic stats info" | 返回的是自定义 `topicPutNums` 结构，且只含已有消息的 topic | 改为 4.9.8 `TopicStatsTable` 线格式（`offsetTable` + fastjson MessageQueue 键 + min/max/lastUpdate），并包含无消息的已创建 topic |
| 3 | 223 消费者状态报 "consumerGroup is required" | 4.9.8 头部字段是 `group`（`GetConsumerStatusRequestHeader`），实现读的是 `consumerGroup` | 兼容 `group` 优先、`consumerGroup` 回退；转发 221 时用 `group` |
| 4 | 300 反序列化失败 `expect {, actual [` | 4.9.8 返回 `GroupList`（`{"groupList":[...]}`），实现返回裸数组 | 包一层 `groupList` |
| 5 | `resetOffsetByTime` 报 "queueId and commitOffset are required" | 222 的 4.9.8 头部是 `ResetOffsetRequestHeader`（topic/group/timestamp/force），实现按旧字段解析 | 改为按 timestamp 重置该 topic 全部队列位点 |
| 6 | `deleteTopicInBroker` 连接 "MatrixTopic" 失败 | 4.9.8 API 参数顺序是 `(brokerAddrSet, topic)`，场景传反 | 工具侧修正（非 broker 缺陷） |

## 4. R948：resetOffsetByTime 收尾 + 场景扩展

### 4.1 222 响应契约（javap 证据）

`MQClientAPIImpl.invokeBrokerToResetOffset` 的字节码显示：

```text
code == 0 && body != null  → ResetOffsetBody.decode(body).getOffsetTable()
否则                       → throw MQClientException(code, remark)
```

原先 broker 返回 `SUCCESS + remark` 但 **body 为空**，因此客户端走 else 分支抛异常。
修复：222 成功时返回 `ResetOffsetBody`（`offsetTable` 的 fastjson MessageQueue 键 + 偏移），
与 202 的键格式一致；Rust 测试断言 body 以 `{"offsetTable":{{` 开头。

### 4.2 新增场景（R948）

| 场景 | 结果 | 说明 |
|---|---|---|
| send_batch | PASS | 官方 `producer.send(List<Message>)` |
| delay_message | PASS | `setDelayTimeLevel(1)`，约 1.1s 后投递 |
| tag_filter | PASS | 订阅 `tagA` 只收到 tagA |
| order_message | PASS | `MessageQueueSelector` 固定队列 |
| transaction_message | PASS | `TransactionMQProducer` + COMMIT 监听器 |

另将 `send_and_consume` 改为先启动消费者再发送，消除首次 rebalance 竞态（原偶发 consumed=9）。

## 5. R949：语义场景扩展（全部通过，无新缺陷）

| 场景 | 结果 | 说明 |
|---|---|---|
| sql92_filter | PASS | `MessageSelector.bySql("region = 'east'")`，只收到 east |
| broadcast_consume | PASS | 两个 BROADCASTING 消费者都收到同一条消息 |
| dlq_after_max_reconsume | PASS | maxReconsumeTimes=0 + RECONSUME_LATER → `%DLQ%` 可读 |
| offset_resume | PASS | 位点提交后重启消费者不再回放旧消息 |

结论：SQL92 过滤、广播消费、重试进 DLQ、位点持久化在官方客户端下均符合预期，
本轮未发现新的 mq-rust 缺陷。

## 6. R950：request-reply（324/325/326）

`producer.request()` + `MessageUtil.createReplyMessage()` 场景从失败到通过，修复 4 个缺陷：

| # | 缺陷 | 根因 | 修复 |
|---|---|---|---|
| 1 | `createReplyMessage` 报 `CLUSTER is null` | 4.9.8 broker 给带 `REPLY_TO_CLIENT` 的请求补 `CLUSTER` 属性，mq-rust 未补 | SEND 路径注入 `CLUSTER` |
| 2 | 324 报 `REPLY_TO_CLIENT missing` | 属性分隔符用反（应为键值 `\u{1}`、属性间 `\u{2}`） | 按协议常量解析 |
| 3 | 325（V2）属性仍缺失 | V1 ext 直接读 `properties` | 325 用 `SendMessageRequest::from_ext(ext, true)` |
| 4 | 326 到达客户端后 `process reply message fail` | 326 继承 V2 头，客户端按 V1 `ReplyMessageRequestHeader` 解码 | 重建 V1 头字段 |

回归测试：`reply_v2_header_is_decoded_and_pushed_as_v1`、`reply_requests_get_the_cluster_property`。

## 7. R955：广播消费确定性

`broadcast_consume` 历史上偶发 `a=0 b=0`（R949/R950 各一次）。根因是广播消费者的位点在
客户端本地、默认从最新位置开始：消息在订阅/路由就绪前发出会被跳过。矩阵场景改为：

1. 预建 `MatrixBroadcastTopic`；
2. `examineConsumerConnectionInfo` 等待两个广播客户端都在线；
3. 发 3 条并断言 `a == b == 3`。

连续 3 次完整矩阵均为 `MATRIX_SUMMARY passed=27 failed=0`（`a=3 b=3`），见
[R955](rounds/R955-broadcast-determinism.md)。

## 8. R951：release 性能复核

| 场景 | 结果 | 参考 |
|---|---|---|
| 异步（2 次） | **16,474 / 17,668 TPS** | R943 14,145 / R929 17,123 |
| 同步 | **9,681 TPS**（p50 270µs，p99 1,058µs） | R943 7,905 / R907 8,065 |
| 消费 | **982 TPS** | R943 978 |
| 同批 RocketMQ 异步 | 15,015 / 14,870 | mq-rust **+18.2%**（2/2） |

结论：管理码、topic 注册、CLUSTER 注入与回复链路改动没有性能回归；详见 [R951](rounds/R951-release-perf.md)。

## 9. 最终结果

```text
MATRIX_SUMMARY passed=27 failed=0
```

- 管理/连接：topic/group CRUD、runtime/config、206/202/203/204/208/300/328、223→221、222、306、215；
- 消息语义：发送+消费、批量、延时、Tag、SQL92、顺序、事务、广播、DLQ 重试、位点恢复。

## 10. 实施规划与步骤

| 轮次 | 内容 | 验收 |
|---|---|---|
| R948 | 222 响应契约 + 批量/延时/Tag/顺序/事务场景 → 22/22 | `MATRIX_SUMMARY failed=0` ✅ |
| R949 | SQL92、广播、DLQ 重试、位点恢复 → 26/26 | `MATRIX_SUMMARY failed=0` ✅ |
| R950 | request-reply（324/325/326）→ 27/27 ✅ | `MATRIX_SUMMARY failed=0` |
| R951 | release 性能复核 → 无回归 ✅ | `MATRIX_SUMMARY failed=0` + 性能区间一致 |
| R952 | 5.x gRPC 场景与文档收尾 | sdk5 smoke + 文档同步 |
| R950 | 扩展矩阵：5.x gRPC（Simple/Push/Admin）与 ACL/TLS 路径；失败项进入缺陷清单 | SDK5 场景全绿 |
| R951 | 性能复核：release 下矩阵场景 + 发送/消费基准，写入 docs/42/39 | 与 R943 区间一致 |
| R952 | 文档收尾：矩阵结果、缺陷清单、已知差异与结论 | docs/20/33/36/51 同步 |

## 11. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 345 passed / 0 failed
docs consistency → OK (tests=345, round=R947)
java-matrix → 16/17（唯一失败项已定位，见 §4）
```
