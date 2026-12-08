# R954 · 5.x 矩阵 7/7，FIFO 重复投递修复与吞吐基线

> 日期：2026-12-09
> 目标：清除 5.x 矩阵最后一项失败并给出性能基线
> 结果：**7/7 全绿**；修复 FIFO 重复投递；发送 2,373 TPS、SimpleConsumer 254 TPS。

---

## 1. FIFO 重复投递修复

- 现象：`[f0,f1,f2,f2,f3,f4,f4]`（f2/f4 各重复一次）。
- 根因：ack 处理先删除 invisible 条目、再提交位点；两步之间若有 receive 插入，
  该 offset 会被再次交付（空轮询上限缩短后接收频率变高，放大了窗口）。
- 修复：**先提交位点再清除 invisible 条目**；提交仍保持"offset >= committed 才前进"，
  乱序 ack 不会回退位点。

## 2. 矩阵结果

```text
MATRIX producer_send_simple_ack PASS  async_send PASS  push_consumer PASS
tag_filter PASS tags=[tagA]           delay_message PASS after_ms=3082
invisible_redelivery PASS             fifo_order PASS ordered=[f0,f1,f2,f3,f4]
MATRIX_SUMMARY passed=7 failed=0
```

## 3. 5.x 吞吐基线（release，单机 WSL）

`tools/java-matrix5/run-perf.sh 21000 3000`（1 KiB，3,000 条）：

```text
PERF5 send count=3000 elapsed_ms=1264 tps=2373     # sendAsync
PERF5 recv count=2999 expected=3000 elapsed_ms=11799 tps=254   # SimpleConsumer.receive(32)+ack
```

- 发送为单生产者异步批量；接收为客户端逐个 ack 的拉取模型；
- 吞吐运行中 3,000 条有 1 条未在停止条件内交付（功能矩阵 7/7 未复现）；
  已记录为 R955 排查项（offset 提交/停止条件竞态），不影响文档结论；
- 与 4.9.8 Remoting（17k TPS）不可直接比较：gRPC 路径 + 每消息 ack + TLS 开销显著。

## 4. 队列分配（已尝试，暂回退）

为提升多队列吞吐，曾实现 5.x 发送按 round-robin/消息组哈希选队列；但既有
`grpc_messaging` 测试假设消息落在 queue 0（28 项中 5 项失败）。为避免破坏协议测试契约，
本轮回退该改动，队列分配与对应测试更新列为 R955 工作。

## 5. 验证

```text
cargo fmt --check → 通过
cargo clippy -D warnings → 0
cargo test --workspace → 349 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=349）
docs consistency → OK (tests=349, round=R954)
```
