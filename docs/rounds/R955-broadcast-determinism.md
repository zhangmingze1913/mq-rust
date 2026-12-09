# R955 · 广播消费确定性 + 两项已定位缺陷的取舍

> 日期：2026-12-09
> 目标：继续完善已知缺陷
> 结果：广播场景 3×**27/27** 稳定；确认队列分配不是缺陷；ack 连续性改动因契约回退。

---

## 1. 广播消费 flake 修复（测试工具）

- 历史现象：`broadcast_consume` 偶发 `a=0 b=0`（R949/R950 各一次）。
- 根因：广播消费者的位点是**客户端本地**的，默认从最新位置开始；
  消息在消费者完成订阅/路由刷新之前发送，就会被广播消费者跳过。
- 修复（`tools/java-matrix`）：
  1. 先 `createAndUpdateTopicConfig` 预建 `MatrixBroadcastTopic`；
  2. 通过 `examineConsumerConnectionInfo` 等待两个广播客户端**都在线**；
  3. 再发 3 条，断言 `a == b == 3`（原断言仅要求非 0）。
- 稳定性：连续 3 次完整矩阵

```text
RUN1 MATRIX broadcast_consume PASS a=3 b=3   MATRIX_SUMMARY passed=27 failed=0
RUN2 MATRIX broadcast_consume PASS a=3 b=3   MATRIX_SUMMARY passed=27 failed=0
RUN3 MATRIX broadcast_consume PASS a=3 b=3   MATRIX_SUMMARY passed=27 failed=0
```

## 2. 队列分配：不是缺陷（撤销规划项）

R954 曾实现 5.x 发送 round-robin 并在测试失败后回退。本轮复核确认：
5.x Java 客户端在 `SystemProperties.queue_id` 中**自行选择队列**（R954 调试中
broker 已收到 queue 1/2/3 的消息，而 broker 代码只是透传 `system.queue_id`）。
因此 broker 侧无需再分配，docs/52 的 "队列分配" 规划项关闭。

## 3. ack 连续性改动：因既有契约回退

尝试让 ack 提交保持连续（存在未确认的更小 offset 时，只提交到该 offset），
并在 `grpc_messaging` 新增回归测试。但既有
`grpc_invisible_duration_controls_redelivery` 明确约定：ack 更高 offset 时
提交可越过仍 invisible 的更小 offset（"committed offset jumps past both"）。
两者语义冲突，本轮**回退**该改动，避免破坏既有契约；已在文档记录取舍。
（吞吐冒烟中 2–6/3000 未交付的现象仍列为观察项，功能矩阵 7/7 未复现。）

## 4. 验证

```text
java-matrix（4.9.8）→ 27/27，连续 3 次
java-matrix5（5.2.2）→ 7/7（R954 树）
cargo test --workspace → 349 passed / 0 failed（Rust 代码无改动）
docs consistency → OK (tests=349, round=R955)
```
