# R956 · ack 提交连续性与 5.x 吞吐长尾定位

> 日期：2026-12-09
> 目标：消除 5.x SimpleConsumer 的"跳位丢失"风险，定位 1500/3000 条吞吐长尾
> 结果：ack 提交改为连续（不越过未确认 offset）+ 测试更新；长尾定位到"未确认重复投递占住 invisible"。

---

## 1. 修复：ack 提交保持连续

- 旧行为：ack offset O 时直接提交到 O+1，即使存在更小的未确认 offset；
  若该 offset 的 invisible 条目尚未过期，消息会被永久跳过（跳位丢失）。
- 新行为：提交目标 = `min(O+1, 最小未确认 offset)`，只前进不回退；
  代价是"已 ack 但后面有更小未确认 offset"的消息会**重新投递**（at-least-once）。

测试：
- 更新 `grpc_invisible_duration_controls_redelivery`：只 ack offset 1 时，
  offset 0 仍占用提交位点，消息 1 会重投；两个都 ack 后队列排空。
- 新增 `grpc_ack_keeps_the_commit_contiguous`：3 条消息，ack 0/2（跳过 1），
  下一次接收必须先重投 `skip-1`，且不回退已 ack 的 0。

## 2. 吞吐长尾定位（1500 条丢 2 条）

诊断方法：`run-perf.sh` 在进程退出前抓 broker `/metrics`；broker 临时打印
空读取时的 `offset/max`。

```text
mq_broker_store_messages 1500          # 1500 条全部落盘
PERF5 recv count=1498 expected=1500
STUCK topic=perf5-topic queue=0 offset=373 max=375   # 2 条卡住
```

- 消息已全部存储，问题在投递侧；
- queue 0 的提交位点停在 373，而 373/374 的 invisible 条目来自**未确认的重复投递**
  （重复投递把条目重新登记，客户端不会再次 ack 同一消息）；
- 即使延长到 62s（超过默认 invisible 60s）仍未投递，说明条目在运行后段被重复登记。

结论：这是 **invisible/ack 的租约管理缺陷**（重复投递后条目残留），不是消息丢失；
功能矩阵 7/7 未复现（消息量小）。R957 计划：ack 时按"同队列已确认位点"清理
重复条目，或对重复投递使用独立的短租约并补集成测试。

## 3. 验证

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed / 0 failed（新增连续提交测试）
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
java-matrix5 → 7/7
docs consistency → OK (tests=350, round=R956)
```
