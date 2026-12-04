# R576 · M1 验收：SYNC 已 ACK 消息在 SIGKILL 后不丢

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M1 第 4 项（验收：kill -9 用例脚本）
> 结果：新增端到端集成测试 `sync_flush_ack_survives_sigkill`：真实 `mq-broker` 进程、SYNC 刷盘、50 条消息、`SIGKILL`、同 store root 重启，`GET_MAX_OFFSET` 仍为 50。测试 152 → 153。

---

## 1. 为什么需要它

R575 把 SYNC 刷盘语义补齐了，但只验证到“`sync()` 会 fsync CQ/Index”。真正要回答的是：

> 客户端收到 `SUCCESS` 之后，broker 被 `kill -9`（没有优雅关闭、没有退出前 flush），已 ACK 的消息还在不在？

这需要真实进程 + 真实协议 + 真实信号，单进程单测证明不了。

---

## 2. 测试设计（`crates/mq-broker/tests/sync_flush_sigkill.rs`）

1. 取两个空闲端口，用 `--flush-disk-type sync` 启动真实二进制（`CARGO_BIN_EXE_mq-broker`），临时 store root，metrics/admin 端口也随机化避免与并行测试冲突。
2. 等待 `127.0.0.1:<port>` 可连接（最多 30s，100ms 轮询）。
3. 通过 Remoting 协议（`mq-protocol` 编码）发送 50 条 `SEND_MESSAGE`，逐条断言 `code == SUCCESS`。
4. 断言 `GET_MAX_OFFSET(30)` == 50。
5. `child.kill()` → SIGKILL，并断言进程非正常退出。
6. 用同一 store root、新端口重启 broker，再次 `GET_MAX_OFFSET`，断言仍为 50。
7. 清理：`Drop` 兜底 kill + 删除临时目录。

覆盖点：

| 断言 | 含义 |
|---|---|
| 50 次 `SEND_MESSAGE` 返回 0 | SYNC 模式 ack 语义 |
| kill 后进程非 0 退出 | 确实是崩溃而非优雅关闭 |
| 重启后 max offset = 50 | commitlog 持久化 + 启动扫描恢复 |
| 无外部依赖 | 不依赖 JDK / Docker / K8s，可在 WSL 直跑 |

---

## 3. 结果

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo test --workspace → 153 passed / 0 failed
cargo fmt --check / clippy -D warnings → 通过
```

`sync_flush_ack_survives_sigkill ... ok`（单测执行约 1–2s）。

---

## 4. 这个测试**不**证明什么

| 边界 | 说明 |
|---|---|
| ASYNC 模式 | 未断言“可能丢”，ASYNC 允许丢窗口；如需验证丢窗口需独立用例 |
| Raft/多副本 | 单机单 shard，`--commitlog-shards 1`；复制路径的掉电语义属 M4 |
| 断电（power loss） | SIGKILL 只杀进程，页缓存仍在；真正掉电验证需要虚拟机/容器断电或 `fsync` 故障注入 |
| CQ/Index 恢复方式 | 重启通过 commitlog 全量 scan 重建，不是 checkpoint/abort 增量恢复（G4 待做） |

这些边界写在这里，避免把“进程崩溃不丢”说成“掉电不丢”。

---

## 5. 下一步

- R577：M1.2（G4）checkpoint/abort 文件 + 启动从末段回退，替代全量 scan；补齐后本测试仍应通过，并新增“1M 消息启动 < 2s”的基准记录。
