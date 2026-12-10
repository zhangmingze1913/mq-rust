# R975 · 有序消费场景修复：矩阵 30/30（R974 的 known gap 为测试夹具缺陷）

> 日期：2026-12-10
> 目标：修复 R974 中 `ordered_consume` 的 known gap
> 结果：**30/30 全部通过**（含有序消费 171ms）。R974 的"缺陷"实为测试夹具错误：
> 消息体不可解析 + 主题碰撞；排查中一度在 broker 侧重复累加 `nextBeginOffset`，
> 已回退。broker 最终无代码改动。

---

## 1. 根因（测试夹具，而非 broker）

1. R974 新增场景把消息体写成 `"o"+i`，监听器却 `Integer.parseInt` → 每次消费抛
   `NumberFormatException`，有序消费按语义**重投同一条**，表现为 `order-0` 反复出现；
2. 该场景复用了已有 `order_message` 的主题 `MatrixOrderTopic` 与组名
   `matrix-order-group`，混入不可解析的历史消息；
3. 修复：消息体改为 `String.valueOf(i)`，改用独立 `MatrixOrderlyTopic` /
   `matrix-orderly-group`。

## 2. 排查中的临时改动（已回退）

- 观察到 pull 响应 `nextBeginOffset` 语义疑点后，曾在 server 侧加
  `next += raw_len`；但该处随后已有 `next_begin = next + raw_len`，造成**重复累加**，
  把 `nextBeginOffset` 推过头，反而使有序消费跳过消息、`suggest_broker` 回归失败；
- 已完整回退，`suggest_broker` 2/2 通过；broker 代码与 R974 一致（无净改动）。

## 3. 结果（4.9.8 矩阵，干净环境）

```text
MATRIX big_message PASS received=3 bytes=3145728
MATRIX multi_consumer_group PASS consumed=20
MATRIX ordered_consume PASS ordered=20 (171ms)
MATRIX_SUMMARY passed=30 failed=0
```

`multi_consumer_group` 的等待上限从 20s 放宽到 60s（双消费者 rebalance 可能跨过
首个 20s 周期），避免夹具抖动。

## 4. 验证

```text
cargo test --workspace → 352 passed（broker 无净改动）
suggest_broker 集成测试 → 2/2 passed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=352，沿用）
java-matrix（4.9.8）→ 30/30
java-matrix5（5.2.2）→ 7/7
docs consistency → OK (tests=352, round=R975)
```

## 5. 下一轮（R976）

1. 继续业务覆盖：批量消费（consumeMessageBatchMaxSize）、延迟消息、事务回查、广播消费；
2. 全链路性能复核（发送/拉取/启动/内存/延迟汇总）；
3. 汇总文档与版本说明，准备交付复核。
