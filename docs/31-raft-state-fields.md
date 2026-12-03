# `/raft/state` 字段语义

> 版本：0.9.0-rc.1  
> 适用：`GET http://<broker-admin>/raft/state`  
> 原则：诊断字段不是业务数据；业务数据以 CommitLog/CQ 为准。

---

## 1. 身份与成员

| 字段 | 含义 |
|---|---|
| `initialized` | 本节点是否已加入/初始化 Raft |
| `members` | 当前 voter 列表；`null` 表示未初始化 |
| `leader` | 当前 leader node id；`null` 表示无 leader |
| `leader_changes` | 本进程观察到的 leader 变化次数 |

## 2. 进度

| 字段 | 含义 |
|---|---|
| `last_applied` | 状态机已 apply 的最后日志 index；`null` 表示未知 |
| `last_log_index` | 本地日志最后 index |
| `messages` | **当前内存保留的消息数**（快照尾部或全量，见下） |
| `total_messages` | 自启动/快照基线以来的**累计消息数**，不随尾部截断 |
| `apply_batches` | 已 apply 的批次数 |
| `apply_messages` | 已 apply 的消息总数（进程内累计） |
| `apply_micros` | apply 总耗时 |
| `apply_max_us` | 单次 apply 最大耗时 |
| `apply_slow` | 超过阈值的慢 apply 次数 |

### `messages` vs `total_messages`

- `MessageSM` 为了内存有界，快照只保存最后 `SNAPSHOT_TAIL_MESSAGES=1000` 条；
- 重启从快照恢复时，`messages` 可能只有 1000 条；
- `total_messages` 由快照/`raft.applied` 持久化，表示累计值；
- 因此：
  - `messages` 不是总写入量；
  - `total_messages` 不是 commitlog 行数；
  - 业务总量请查 CommitLog/CQ 或消费统计。

## 3. 持久化阶段

| 字段 | 含义 |
|---|---|
| `persist_us` | CommitLog 落盘阶段总耗时 |
| `register_us` | 注册/去重阶段 |
| `dedup_us` | 去重耗时 |
| `index_us` | 索引总耗时 |
| `index_maps_us` | 内存索引 |
| `index_log_us` | index_log 写入 |
| `index_file_us` | IndexFile 写入 |
| `cq_us` | CQ 更新 |
| `phase_batches` | 统计的阶段批次数 |
| `index_log_pending` | 异步 index_log 队列积压（同步模式为 0） |

## 4. CommitWriter

| 字段 | 含义 |
|---|---|
| `writer_encode_us` | 编码累计 |
| `writer_write_us` | 写入累计 |
| `writer_send_us` | 发送任务累计 |
| `writer_recv_us` | 等待 writer 回复累计（含排队） |

## 5. Raft RPC

| 字段 | 含义 |
|---|---|
| `rpc_connect_us` | TCP 建连累计耗时（仅 leader 侧统计） |
| `rpc_exchange_us` | 请求往返累计耗时 |

两者均为进程内累计值，不是单次延迟；需要结合请求数看趋势。

## 6. 查询

| 字段 | 含义 |
|---|---|
| `index_queries` / `index_query_us` | IndexFile 查询次数/耗时 |
| `msg_index_queries` / `msg_index_query_us` | msg_index 查询次数/耗时 |

## 7. 日志保留

```text
MQ_RAFT_MAX_IN_SNAPSHOT_LOG_TO_KEEP   默认 1,000,000
MQ_RAFT_SNAPSHOT_INTERVAL_SECS        CLI --raft-snapshot-interval-secs
```

- 值越小，purge 越激进、磁盘越省；
- keep=0 时只保留快照；
- 频繁快照/purge 会降低吞吐，需按 RTO/磁盘权衡。

## 8. 边界

- 这些字段用于诊断，不构成业务 SLA；
- 单次采样不能代表稳定性能；
- `total_messages` 在极端崩溃窗口可能滞后一条 entry（`raft.applied` 每 entry 写）。
