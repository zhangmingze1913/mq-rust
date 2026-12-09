# R958 · 未发送帧租约回收（ReceiveStream）

> 日期：2026-12-09
> 目标：把 invisible 租约登记与帧的实际发送解耦，回收未送达帧的租约
> 结果：实现 `ReceiveStream` 回收；功能 7/7；吞吐长尾仍为 1–2/1500（客户端取消路径）。

---

## 1. 实现

- 新增 `ReceiveStream`（自定义 `tokio_stream::Stream`）：
  - 扫描阶段仍预留 invisible 租约（防止并发 receive 重复投递同一 offset）；
  - 每 yield 一帧即"保留"对应租约；
  - `Drop` 时把**尚未 yield** 的租约从 invisible 表移除——客户端中途取消/超时不会留下
    "从未送达却占住位点"的租约。
- 状态帧（BadRequest/Ok 终止帧）租约为 `None`。

## 2. 验证

```text
cargo test --workspace → 350 passed / 0 failed（grpc_messaging 29 项全绿）
java-matrix5 → 7/7
PERF5 1500：RUN1 1498/1500、RUN2 1499/1500（仍偶发长尾）
```

## 3. 结论与剩余项

- 租约回收修复了"批次取消留下未送达租约"的路径，但吞吐长尾仍偶发；
- 现有证据（消息全部落盘、卡住 offset 提交位点不动、延长等待无改善）指向
  **客户端在收尾阶段取消/丢弃已缓冲帧** 的行为，服务端已无未回收租约；
- 继续排查需要 gRPC 传输层帧级日志（客户端侧），列为 R959+；
- 该长尾不影响 27/27、7/7 功能矩阵与正常消费（重投语义仍为 at-least-once）。

## 4. 验证门禁

```text
cargo fmt --check / clippy -D warnings → 0
cargo test --workspace → 350 passed / 0 failed
acceptance.sh quick → gate/sdk4/sdk5/sdk_lazy/admin_smoke 全 PASS（TOTAL=350）
docs consistency → OK (tests=350, round=R958)
```
