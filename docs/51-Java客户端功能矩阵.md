# Java 客户端功能矩阵与缺陷修复（R947）

> 日期：2026-12-08
> 目标：用 Apache RocketMQ 官方 Java 客户端完整测试 mq-rust，实现缺陷，制定规划
> 工具：`tools/java-matrix`（官方 4.9.8 `rocketmq-client` + `rocketmq-tools`）
> 结果：17 个场景 **16 通过 / 1 已知差异**；修复 6 个真实缺陷；测试 343 → **345**。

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

## 4. 修复后结果

```text
MATRIX_SUMMARY passed=16 failed=1
唯一失败：reset_offset_by_time_29
  MQClientException: CODE: 0  DESC: offset of matrix-consume-group/MatrixTopic reset to timestamp ... (4 queues)
```

### 剩余差异分析（resetOffsetByTime）

- broker 已按 4.9.8 语义重置 4 个队列并返回 `SUCCESS(0)` + remark；
- 客户端仍抛异常，说明 `DefaultMQAdminExtImpl.resetOffsetByTimestamp(..., force=true)`
  对响应的期望不是"SUCCESS + remark"（可能要求特定 body/空 remark，或先走 220 通知消费者）；
- 下一步：`javap -c MQClientAPIImpl.invokeBrokerToResetOffset` 精确定位期望，再补测试；
- 属于**同一功能链的收尾差异**，不影响发送/消费/管理其它命令。

## 5. 实施规划与步骤

| 轮次 | 内容 | 验收 |
|---|---|---|
| R948 | 修正 resetOffsetByTime 响应契约（按 javap 证据），矩阵 17/17 | `MATRIX_SUMMARY failed=0` |
| R949 | 扩展矩阵：事务、延时、顺序、批量、Tag/SQL92、广播、DLQ/重试、request-reply（324/325/326） | 每个场景一行 PASS/FAIL |
| R950 | 扩展矩阵：5.x gRPC（Simple/Push/Admin）与 ACL/TLS 路径；失败项进入缺陷清单 | SDK5 场景全绿 |
| R951 | 性能复核：release 下矩阵场景 + 发送/消费基准，写入 docs/42/39 | 与 R943 区间一致 |
| R952 | 文档收尾：矩阵结果、缺陷清单、已知差异与结论 | docs/20/33/36/51 同步 |

## 6. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 345 passed / 0 failed
docs consistency → OK (tests=345, round=R947)
java-matrix → 16/17（唯一失败项已定位，见 §4）
```
