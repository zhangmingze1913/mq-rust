# R952 · 5.x Java 客户端矩阵：建立基线并修复 gRPC 超时缺陷

> 日期：2026-12-09
> 目标：用官方 `rocketmq-client-java` 测试 mq-rust 的 5.x gRPC 支持
> 结果：新增 `tools/java-matrix5`（7 场景，4 通过）；修复客户端超时被忽略的缺陷；测试 **348**。

---

## 1. 新工具

`tools/java-matrix5`：Maven 工程依赖官方 `rocketmq-client-java:5.2.2`；
`run-matrix.sh` 生成自签证书、启动带 gRPC/TLS 的 broker（`MQ_GRPC_FIFO_GROUPS`），
输出 `MATRIX PASS/FAIL` 与汇总。覆盖：发送+SimpleConsumer ack、async send、
PushConsumer、Tag 过滤、延时投递、invisible 重投、FIFO 顺序。

## 2. 基线结果

```text
MATRIX_SUMMARY passed=4 failed=3
PASS：producer_send_simple_ack、async_send、push_consumer、fifo_order
FAIL：tag_filter、delay_message、invisible_redelivery
```

## 3. 修复：gRPC 客户端超时被忽略

- 现象：`tag_filter`/`invisible` 报 `UNKNOWN: HTTP status code 200`（`grpc-message=Timeout expired`），
  `delay_message` 报 `DEADLINE_EXCEEDED`；
- 根因：`receive_message` 固定长轮询 15s（`MQ_GRPC_LONG_POLL_MS`），超过客户端
  `awaitDuration`（测试 3–5s），客户端取消后服务端返回 trailers-only 响应；
- 修复：解析 `grpc-timeout`，长轮询取 `min(配置值, 客户端预算-200ms)`（下限 50ms）；
- 测试：`client_deadline_budget_parses_grpc_timeout`。

## 4. 剩余语义缺口（下一轮修复）

1. **Tag 过滤**：`ReceiveMessageRequest.filter_expression` 未在 broker 侧生效；
2. **延时投递**：`delivery_timestamp` 消息对 gRPC 读取不可见；
3. **invisible 重投**：`changeInvisibleDuration` 后未重新投递。

详见 [docs/52](../52-5.x客户端功能矩阵.md) §4–§5（R953–R957 计划）。

## 5. 验证

```text
cargo fmt --check → 通过
cargo clippy -D warnings → 0
cargo test --workspace → 348 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（QUICK_EXIT=0, TOTAL=348）
docs consistency → OK (tests=348, round=R952)
```
