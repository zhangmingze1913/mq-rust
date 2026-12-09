# R957 · 重复投递租约清理与长尾复诊

> 日期：2026-12-09
> 目标：清理重复投递残留的 invisible 租约，复测 1500 条吞吐
> 结果：新增防御性清理；复测仍偶发 1498/1500，根因收敛到"批次/流取消后租约未回收"。

---

## 1. 新增：重复投递租约清理

ack offset O 时，对同队列中 `offset < O` 且 `delivery_attempts >= 2`（即重复投递过）
的 invisible 条目进行释放，避免客户端不再 ack 的重复副本长期占住提交位点。
正常路径（attempt=1）不受影响，`grpc_invisible_duration_controls_redelivery` 等既有契约保持。

## 2. 复测结果（1500 条）

```text
RUN1 PERF5 recv count=1498 expected=1500
RUN2 PERF5 recv count=1500 expected=1500
```

清理未完全消除长尾，说明卡住的 offset 只被投递过 **1 次**（attempt=1）却未收到 ack。

## 3. 根因收敛

结合 `STUCK queue=0 offset=373 max=375` 与"消息已全部落盘"：

- `receive_message` 在返回帧**之前**就为整个批次登记 invisible 租约；
- 若客户端在批次传输中取消/超时（gRPC 流取消），部分帧未到达客户端，
  但这些 offset 的租约已存在，客户端不会 ack —— 提交位点被占住直至租约过期；
- 功能矩阵消息量小，未触发；吞吐场景在收尾阶段更容易出现。

## 4. R958 计划

1. 租约登记改为"帧实际写入流之后"（或在流取消/错误时回收本批次租约）；
2. 为 `ReceiveMessage` 增加取消感知：drop 未发送帧的租约；
3. 复测 1500/3000 条至无缺口，并纳入 `run-perf.sh` 的验收输出。

## 5. 验证

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
java-matrix5 → 7/7
docs consistency → OK (tests=350, round=R957)
```
