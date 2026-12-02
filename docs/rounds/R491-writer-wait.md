# R491 · writer 发送/等待分段

> 日期：2026-12-03  
> 结果：`submit_batch` 拆成 send 与 recv 两段累计，`/raft/state` 暴露 `writer_send_us`、`writer_recv_us`。

---

## 1. 变更

```text
send_started -> tx.send
recv_started -> rx.recv
```

`/raft/state` 新增：

```json
{"writer_send_us":0,"writer_recv_us":0}
```

## 2. 目的

persist 12.7M 中，writer 内部 encode+write 仅约 2.2M；剩余约 10M 需要定位：

- `writer_send_us` 高 -> 队列/调度；
- `writer_recv_us` 高 -> 等 writer 处理；
- 两者都低 -> 计时边界或其它路径。

## 3. 验证

```text
workspace: 138 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- send 对无界 channel 通常立即返回；
- recv 包含 writer 处理 + 回复；
- 未实测。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（138 项）
```
