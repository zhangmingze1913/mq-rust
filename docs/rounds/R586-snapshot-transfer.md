# R586 · M4.2：快照传输与追赶（G8）

> 日期：2026-12-04
> 计划来源：[33-对标复评与实施计划](../33-对标复评与实施计划.md) M4 第 2 项（G8）
> 结果：`RaftNetworkV2::full_snapshot` 从 `Unreachable` 改为真实传输（新增 `RpcRequest::Snapshot`，携带 vote/meta/data，服务端调用 `install_full_snapshot`）；Raft 与 TC 的状态机在安装快照后更新 `current`（可继续向下游转发）；TC 网络的 `unimplemented!()`（release `panic=abort` 会杀进程）改为直接调用同进程 peer 的安装接口。测试 173 → 174。

---

## 1. 问题（复评证据）

- `crates/mq-raft/src/lib.rs`：`full_snapshot` 直接返回 `StreamingError::Unreachable("snapshot transfer not enabled")` → 落后副本无法通过快照追平，只会永久落后（仓库自身 R498 事故记录 1000 vs 1280 即此机制）。
- `crates/mq-tc/src/lib.rs`：TC 网络 `full_snapshot` 是 `unimplemented!()`，release `panic = "abort"` 下会直接终止整个 TC 进程。
- 两个状态机的 `install_snapshot` 虽实现了状态恢复，但没有更新内存中的 `current` 快照，导致刚追平的节点无法再把快照传给其他落后节点。

## 2. 实现

### 2.1 Raft 快照 RPC（`mq-raft/src/lib.rs`）

- 新增 `SnapshotRpc { vote, meta, data }` 与 `RpcRequest::Snapshot` / `RpcResponse::Snapshot(Result<SnapshotResponse, String>)`，复用既有 MQB1/MQB2 帧与连接逻辑。
- `NetworkClient::full_snapshot`：读取本地 `Snapshot` 的 `Cursor` 数据，一次 RPC 发送（当前快照是“尾 1000 条”规模，单包可接受），返回 `SnapshotResponse`。
- 服务端分发：构造 `openraft::storage::Snapshot { meta, snapshot: Cursor::new(data) }`，调用 `raft.install_full_snapshot(vote, snapshot)`。
- `MessageSM::install_snapshot` 增加：`*self.current = Some(Snapshot { meta, data })`，使安装后的节点可继续转发快照。
- 新增运维/测试入口：`purge_log_upto(upto)`（openraft `trigger().purge_log`）。

### 2.2 TC 快照（`mq-tc/src/lib.rs`、`state.rs`）

- TC 的 peer 是**同进程内的 Raft 句柄**，`full_snapshot` 直接 `peer.install_full_snapshot(vote, snapshot)` 并映射错误为 `StreamingError::Unreachable`，不再 `unimplemented!()`。
- `StatusSM::install_snapshot` 同样更新 `current`。

## 3. 测试（+1）

`lagging_node_catches_up_via_snapshot`（multi_thread）：
1. 3 voter 配置，只启动 2 个节点（满足多数派）并选出 leader；
2. 写入 5 条消息并等待复制；
3. leader `snapshot_now()` → `purge_log_upto(applied)`，使日志无法用于 AppendEntries 追赶；
4. 启动第 3 个节点（空日志）；
5. 断言其在 20s 内通过**快照**恢复到 5 条消息且内容完全一致。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 174 passed / 0 failed
```

## 4. 未覆盖与后续

| 项 | 说明 |
|---|---|
| 分块流式传输 | 当前整包发送；快照远大于 1000 条（`MQ_SNAPSHOT_FULL=1`）时需要分块 + 断点续传 |
| 快照文件 fsync | 安装/构建的持久化路径未单独 fsync（M4.4） |
| TC 跨进程快照 | TC peer 是同进程句柄，跨进程部署需要独立的 RPC 通道 |
| K8s/容器复验 | 真集群杀节点、PVC 重建后的快照追赶待容器环境恢复 |
| 快照压缩 | 未做（可用 MQB2 LZ4） |

## 5. 下一步

- R587：M4.3——quorum/主从语义（按位点 ack、重连 offset 协商/截断）或 G10；随后 M4.4 部署清单接线与 health 真实化。
