# R678 · 索引化启动原型（lazy startup，1M 启动 -42%）

> 日期：2026-12-05
> 计划来源：[35-阶段复核](../35-阶段复核-G清单与1.0路线.md) P1（索引化启动）
> 结果：新增 `BrokerStore::open_lazy`：跳过 commitlog 扫描/回放，按 ConsumeQueue 目录树恢复 topic/queue 与逻辑长度，消息按需经 CQ 读取。1M 冷启动 **24.8s → 14.3s（-42%）**，仍未达 <2s。测试 266 → 267。

---

## 1. 实现

- `QueueState` 新增逻辑长度 `len`（`messages` 在 lazy 模式下为空）；
- 所有位点计算（append 位点、`max_offset`、时间戳偏移、retention 丢弃）改用 `base_offset + len`；
- `BrokerStore::open_lazy(root, queues, shards)`：线程局部标记，打开路径据此：
  - 跳过 `CommitLog::scan()`（不逐条解码 commitlog）；
  - 用 `mq_store` 新增的 `CommitLog::open_dir_unrecovered_with_format`（不扫描/不恢复）打开分片；
  - `load_lazy_queues()`：扫描 `<root>/cq/<topic>/<queue>/`，用 CQ 条目数作为队列长度，`base_offset` 从 `retention.json` 取；
- 读路径沿现有 `read_from_cq`：按 CQ entry 的 commitlog offset 读取消息，无需全量入内存；
- `bench-store --open-only --lazy-open` 测冷启动。

## 2. 实测（1M × 64B，WSL 6 vCPU/6GB/SSD）

| 指标 | R677 | R678 |
|---|---|---|
| 批量写入 | 18.7s | 18.3s（54.5k/s） |
| 冷启动回放 | 30.3s | 24.8s |
| 冷启动快照 | 42.0s | 30.5s |
| **冷启动 lazy（CQ 索引）** | — | **14.3s** |

```text
== cold open without snapshot (commitlog replay)
open_only ms=24763 snapshot=false messages=1000000 bytes=64000000
== cold open lazy (CQ index only)
open_only ms=14272 snapshot=false messages=0 bytes=0
```

## 3. 结论

- lazy 启动比回放快 42%，但 **14.3s 仍远高于 <2s**；
- lazy 模式 `messages=0` 是预期（不载入消息），读路径通过 CQ 按需读取；
- 剩余热点未定位：CQ 目录扫描/`ConsumeQueue::open`、`CommitLog::open_layout`、四个分片打开等；需要 profile 后再优化（下一步）。
- lazy 模式为**原型**：retention、`topic_stats`、`offset_by_timestamp`、索引查询等依赖内存消息列表的能力在此模式下退化，已记录；broker 尚未默认启用。

## 4. 测试

`store_lazy.rs::lazy_open_serves_messages_on_demand`：
1. 写入 100 条；
2. `open_lazy` 后 `max_offset=100`（来自 CQ）；
3. `read(0,10)` 返回 10 条且 body 正确、end=100；
4. 再 append 一条 → `queue_offset=100`，`max_offset=101`，可读回。

```text
环境：WSL Ubuntu 24.04.5 / rustc 1.100.1 / protoc 3.21.12
cargo fmt --check → 通过
cargo clippy --workspace --all-targets -- -D warnings → 0 警告
cargo test --workspace → 267 passed / 0 failed
```

## 5. 下一步

- R679：profile lazy open 的 14s（CQ open/len、CommitLog open_layout），把启动压到秒级；随后再考虑 broker 默认启用。
