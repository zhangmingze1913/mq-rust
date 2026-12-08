# R947 · Java 客户端功能矩阵：发现并修复 6 个缺陷

> 日期：2026-12-08
> 目标：用官方 RocketMQ Java 客户端完整测试 mq-rust，实现缺陷，制定规划
> 结果：新增 `tools/java-matrix`（17 场景），首轮 8/17 → 修复后 **16/17**；测试 **345**；quick 全绿。

---

## 1. 新工具

`tools/java-matrix`：Maven 工程依赖官方 `rocketmq-client`/`rocketmq-tools` 4.9.8，
`run-matrix.sh` 启动全新 namesrv+broker 并逐场景输出 `MATRIX ... PASS/FAIL` 与
`MATRIX_SUMMARY`。见 [docs/51](../51-Java客户端功能矩阵.md)。

## 2. 首轮测试发现（8/17）

失败 9 项，其中 6 项是 mq-rust 真实缺陷：

1. 17 createTopic 后 206/topic list 不含新 topic（namesrv 未合并注册内容、broker 未即时注册）；
2. 202 返回自定义结构，`mqadmin stats` 无法解析（缺 `offsetTable` 线格式）；
3. 223 读 `consumerGroup` 而 4.9.8 头部字段是 `group` → 消费者状态不可用；
4. 300 返回裸数组，4.9.8 期望 `{"groupList":[...]}`；
5. 222 按旧字段（queueId/commitOffset）解析，`resetOffsetByTime` 不可用；
6. 工具侧：`deleteTopicInBroker` 参数顺序错误（非 broker 缺陷）。

另有 2 项为测试工具问题：消费者默认从 LAST 开始（改为 FIRST）、生产者心跳注册需等待（sleep）。

## 3. 实现

| 文件 | 变更 |
|---|---|
| `crates/mq-broker/src/main.rs` | 新增 `register_kick`（`Notify`）；注册循环 `select!` 支持即时重注册 |
| `crates/mq-broker/src/server.rs` | 17/215 触发 `register_kick`；202 输出 4.9.8 `TopicStatsTable` 线格式；222 改为 `ResetOffsetRequestHeader` 语义（topic/group/timestamp/force，按时间重置全队列）；223 读 `group`；300 包 `groupList` |
| `crates/mq-namesrv/src/server.rs` | REGISTER_BROKER 携带的 topicConfigTable 合并进 206 的 topic 集合 |
| `tools/java-matrix/` | 新增 Maven 工程、`Matrix.java`、`run-matrix.sh`、README |
| 测试 | 新增 `register_broker_with_topics_updates_topic_list`、`topic_stats_uses_rocketmq_offset_table_shape`；更新 222/300/202/223 相关断言 |

## 4. 修复后结果

```text
MATRIX_SUMMARY passed=16 failed=1
唯一失败：reset_offset_by_time_29（客户端对 222 SUCCESS+remark 仍抛异常）
```

剩余项已定位到客户端响应契约，计划在 R948 用 `javap -c` 精确对齐后收尾（见 docs/51 §5）。

## 5. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 345 passed / 0 failed
acceptance.sh quick → 见完成记录
java-matrix → 16/17
```

## 6. 后续（docs/51 §5 规划）

R948 修 222 响应契约 → 17/17；R949 扩展事务/延时/顺序/批量/过滤/广播/DLQ/回复消息；
R950 扩展 5.x gRPC 与 ACL/TLS；R951 性能复核；R952 文档收尾。
