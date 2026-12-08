# R948 · 222 响应契约修复 + Java 矩阵扩展到 22 场景全绿

> 日期：2026-12-09
> 目标：继续用官方 Java 客户端测试并修复缺陷
> 结果：修正 222 `ResetOffsetBody` 契约（resetOffsetByTime 通过）；新增批量/延时/Tag/顺序/事务 5 个场景；矩阵 **22/22 全绿**。

---

## 1. 剩余缺陷修复

R947 的唯一失败 `reset_offset_by_time_29` 根因由 `javap -c`
`MQClientAPIImpl.invokeBrokerToResetOffset` 确认：

```text
if (response.code == 0 && response.body != null) {
    return ResetOffsetBody.decode(body).getOffsetTable();
}
throw new MQClientException(code, remark);
```

broker 原先返回 `SUCCESS + remark` 但 body 为空 → 客户端走 else 抛异常。
修复：222 成功时返回 `{"offsetTable":{{"brokerName":..,"queueId":..,"topic":..}:offset,...}}`，
与 202 的 MessageQueue 键格式一致；Rust 测试断言 body 形状。

## 2. 新增 Java 场景

| 场景 | 结果 |
|---|---|
| send_batch（`producer.send(List<Message>)`） | PASS |
| delay_message（delayLevel=1，约 1.1s 投递） | PASS |
| tag_filter（订阅 tagA 只收 tagA） | PASS |
| order_message（MessageQueueSelector 同队列） | PASS |
| transaction_message（TransactionMQProducer COMMIT） | PASS |

`send_and_consume` 改为先启动消费者再发送，消除首次 rebalance 竞态（此前偶发 consumed=9）。

## 3. 最终矩阵

```text
MATRIX_SUMMARY passed=22 failed=0
```

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0
cargo test --workspace → 345 passed / 0 failed
acceptance.sh quick → 见完成记录
docs consistency → OK (tests=345, round=R948)
java-matrix → 22/22
```

## 5. 后续（docs/51 §6）

R949 扩展 SQL92/广播/DLQ/重试/request-reply 与位点语义；R950 扩展 5.x gRPC 与 ACL/TLS；
R951 release 性能复核；R952 文档收尾。
