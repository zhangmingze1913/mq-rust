# R417 · Raft 写路径分析：批量已是 256，瓶颈在复制/提交

> 日期：2026-12-01  
> 结果：确认批量发送已走 `write_batch`，Raft 慢在复制/提交而非 broker 逐条写。

---

## 1. 代码路径

- 批量 `SEND_BATCH_MESSAGE`：`server.rs:813` 调 `raft.write_batch(commands)`；
- 单条 `SEND_MESSAGE`：`server.rs:658` 调 `raft.write`；
- `MessageRaft::write_batch` 把 256 条打包成一个 `ClientRequest`，一次 `client_write`；
- 提交后 `wait_applied` 等最后一条出现在 store。

参考：

```text
crates/mq-broker/src/server.rs:813
crates/mq-raft/src/lib.rs:1008  write_batch
crates/mq-raft/src/lib.rs:1023  client_write
```

## 2. 观测

| 配置 | 600s sent | p50 | p99 |
|---|---|---|---|
| 3 副本 Raft | 1.0–1.14M | 88–100ms | 13–53s |
| 无 Raft | 4.92M | 34ms | 1s |

批量已是 256，所以差距主要来自：

1. 复制到 2 个 follower 的 RTT/序列化；
2. openraft 的 append/commit/apply 调度；
3. follower 落盘 `sync_data`；
4. JSON 编解码 256 条消息。

## 3. 可做的优化（未实施）

- 调整 openraft 复制并发/`max_payload_entries`；
- 把消息体改为二进制编码，减少 JSON 开销；
- follower 批量 fsync（group commit）；
- 单副本 Raft 基线，分离“协议开销”和“复制开销”。

## 4. 决定

不在本轮盲目改 Raft 参数；先补单副本基线与 profile，避免把复制成本误判为代码问题。

## 5. 质量门禁

```text
workspace: 130 项通过（无代码改动）
```
