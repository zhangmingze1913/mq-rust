# R953 · 5.x gRPC：Tag/SQL 过滤、延时投递、invisible 重投

> 日期：2026-12-09
> 目标：修复 5.x Java 客户端矩阵中的语义缺陷
> 结果：修复 3 项（Tag/SQL 过滤、延时可见性、invisible 重投），矩阵 **6/7**；测试 **349**。

---

## 1. 三项修复

| 缺陷 | 根因 | 修复 |
|---|---|---|
| Tag / SQL 过滤未生效 | `ReceiveMessageRequest.filter_expression` 被忽略 | 新增 `matches_grpc_filter`：`*`、`tagA`、`tagA\|\|tagB`、SQL92（`filter::matches_sql92`），扫描时过滤 |
| 延时消息迟到约 15s | 到期 append 由后台任务完成，未唤醒 gRPC 接收流 | 接收循环每 100ms 复查（`timeout(slice, notified)`），到期消息约 2s 内可见 |
| invisible 后不重投 | 客户端逐队列串行 ReceiveMessage，单队列空轮询占满窗口，其它队列饿死 | 空轮询上限 **500ms**，并继续受 `grpc-timeout` 预算约束 |

## 2. 结果

```text
producer_send_simple_ack PASS   async_send PASS   push_consumer PASS
tag_filter PASS tags=[tagA]     delay_message PASS after_ms=2142
invisible_redelivery PASS       fifo_order FAIL [f0,f1,f2,f2,f3,f4,f4]
MATRIX_SUMMARY passed=6 failed=1
```

## 3. 剩余缺口：FIFO 重复投递

出现 `f2/f4` 重复，初步定位为 ack 与重投的竞态（接收节奏变快后，ack 尚未提交位点时同 offset 被再次交付）。
R954 计划：在 ack 与接收之间增加"待确认位点"屏障，补 Rust 测试，矩阵目标 7/7。

## 4. 验证

```text
cargo fmt --check → 通过
cargo clippy -D warnings → 0
cargo test --workspace → 349 passed / 0 failed（新增 grpc_filter_matches_tags_and_sql）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=349）
docs consistency → OK (tests=349, round=R953)
```
