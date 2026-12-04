# R588 · M4.3：主从 ack 按位点 + 重连 offset 协商（G10）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M4 第 3 项（G10）
> 结果：quorum 判定从「收到几个 ack 帧」改为「有多少副本的 ack **物理位点 ≥ 本次写入位点**」；副本重连时先上报自身已持久化位点，master 从该位点**增量重放**（不再全量重放）；follower ack 也改为上报位点。测试 174 → 176。

---

## 1. 问题（复评证据）

审计 `audit-2026-12-ha.md §1.4`：

- `store.rs` 的 `sync_replicate` 等待 `replica_ack_events >= before + quorum`：**ack 帧计数**，慢副本连发多个旧 ack 就能“凑数”提交，实际数据可能未落盘；
- `add_replica` 无条件 `replay_to`：副本每次重连都**全量重放**，数据量大时会把网络/磁盘打满；
- 副本 ack 内容是“已收到条数”（`acked += 1`），与 master 的物理位点没有对应关系，无法判断“是否覆盖本次写入”；
- 没有重连位点协商，也没有“副本多出/分叉尾部”的处理（截断）。

## 2. 实现

### 2.1 协议（follower → master）

1. 连接建立后，follower 先发送 8 字节大端 `resume = store.replica_position()`（自身 CommitLog 已持久化物理位点）；
2. master 读取该值（2s 超时，失败按 0 处理），随后 `replay_to(stream, resume)`：**只重放 `physical_offset >= resume` 的消息**；
3. 此后每成功 `append` 一条，follower 回复 8 字节**位点**（`store.replica_position()`），不再回复计数。

### 2.2 master 端（`crates/mq-broker/src/store.rs`）

- 新增 `replica_ack_slots: Vec<Arc<AtomicI64>>`：每个副本一个槽，记录该副本已确认到的位点；
- `acked_replicas(target)`：统计位点 ≥ target 的副本数；
- `sync_replicate` 等待条件：`acked_replicas(msg.physical_offset) >= replica_quorum`，超时仍返回 `replica ack timeout`；
- `replica_acked` 改为 `fetch_max`（保留“最高已确认位点”观测值）；
- 新增 `replica_position()`（本地位点）与 `read_replica_position()`（握手读取）。

### 2.3 语义变化

| 场景 | 之前 | 现在 |
|---|---|---|
| quorum=1 单副本 | 收到任意 1 个 ack 帧即通过 | 该副本位点必须 ≥ 本次写入位点 |
| 副本重连 | 全量重放 | 从上报位点增量重放 |
| quorum=2 但只有 1 个副本 | 两个 ack 帧可能来自同一副本 → 误通过 | 只有 1 个副本位点覆盖 → 超时失败 |

## 3. 测试（+2）

- `replica_resumes_from_announced_position`：写 5 条，副本上报第 3 条的物理位点 → 只收到 `replay-2/3/4` 三帧，验证增量重放。
- `quorum_tracks_acked_offsets`：
  - quorum=1，后台把副本槽置为 `i64::MAX`（**无 ack 帧**）→ `append` 成功，证明按位点而非帧计数；
  - quorum=2（仅 1 个副本）→ `append` 在 100ms 超时返回错误。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 176 passed / 0 failed
```

## 4. 未覆盖（G10 剩余）

| 项 | 说明 |
|---|---|
| 分叉尾部截断 | follower 若有多余/分歧尾部，当前只重放、不截断；RocketMQ/raft 需要按位点回退 |
| 多分片映射 | `replica_position()` 取各分片最大长度；多分片副本的按分片位点未分别协商 |
| 协议兼容 | 新协议与旧版本不兼容（同一版本内 master/follower 一起升级） |
| 真实双进程/容器验证 | 需容器环境跑 master+follower 推拉与断连重连 |
| `--sync-replicate` 默认值 | 仍默认关闭，避免未验证的性能回退；文档标注开启条件 |

## 5. 下一步

- R589：G10 剩余（分叉截断 + 分片位点）或 M5（协议/功能：5.x gRPC 数据面 0/17 起始项，或 mq-client 不再是 stub）。
